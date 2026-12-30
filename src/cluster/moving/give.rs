//! The thread that gives other nodes what they ask for, and deletes what they have.

use super::*;

impl Files {
    pub(super) fn give_all(&self, to_give: Receiver<Give>) {
        for give in to_give {
            match give {
                Give::Request {
                    shard,
                    to,
                    request,
                    responder,
                } => {
                    let response = match request {
                        MoveRequest::Log(offset) => self.read_log(shard, offset),
                        MoveRequest::Give => self.give(shard, to),
                        MoveRequest::Share => self.share(shard),
                        MoveRequest::Take | MoveRequest::Copy => {
                            unreachable!("it goes to the other thread")
                        }
                    };
                    let response = response.unwrap_or_else(MoveResponse::Failed);
                    let given = match &response {
                        MoveResponse::Given(epoch, _) => Some(*epoch),
                        _ => None,
                    };
                    responder.respond(Response::Move(response));
                    // The connection of the request may have been replaced before the shard was given
                    // away. Then nobody gets the response, and the new connection has already said what
                    // was given away before. This also makes the other node try again if it fails.
                    if let (Some(epoch), Some(link)) = (given, self.actors.places().link(to)) {
                        link.send(Frame::Given(vec![(shard, epoch)]));
                    }
                }
                Give::Members(shards) => {
                    for shard in shards {
                        if let Err(e) = self.drop_copy(shard) {
                            eprintln!("can't delete the old copy of shard {}: {e}", shard.0);
                        }
                    }
                }
                Give::Running(shards) => {
                    for (shard, epoch) in shards {
                        self.forget(shard, epoch);
                        self.drop_old_copy(shard, epoch);
                    }
                }
            }
        }
    }

    fn read_log(&self, shard: ShardId, offset: u64) -> Result<MoveResponse, String> {
        let holding = self.node.read().get(shard).cloned();
        let holding = holding.ok_or_else(|| format!("shard {} isn't on this node", shard.0))?;
        let end = match holding.given {
            Some(given) => Some(given.end.len),
            None => self.actors.places().log_end(shard),
        };
        let read = read_log(&log_path(self.node.dir(), shard), offset, end);
        let (bytes, len) = read.map_err(|e| format!("can't read the log: {e}"))?;
        Ok(MoveResponse::Log { bytes, len })
    }

    fn give(&self, shard: ShardId, to: u16) -> Result<MoveResponse, String> {
        let holding = self.node.read().get(shard).cloned();
        let holding = holding.ok_or_else(|| format!("shard {} isn't on this node", shard.0))?;
        if !holding.copies.is_empty() {
            return Err("it has several copies".into());
        }
        if let Some(given) = holding.given {
            if given.to != to {
                return Err(format!("it is on its way to node {}", given.to));
            }
            return Ok(MoveResponse::Given(holding.epoch, given.end));
        }
        let end = self.actors.stop(shard);
        let end = end.ok_or("the shard has failed, so its node has to be restarted first")?;
        let end = LogEnd::from(end);
        let epoch = holding.epoch.next();
        let changed = self.change(|node| {
            for holding in node.shards.iter_mut().filter(|h| h.shard == shard) {
                holding.epoch = epoch;
                holding.given = Some(Given { to, end });
            }
        });
        // Whether the file has changed is not certain, so the shard can't start again here.
        changed.map_err(|e| format!("can't write the file NODE, so restart the node: {e}"))?;
        eprintln!("shard {} now belongs to node {to}", shard.0);
        Ok(MoveResponse::Given(epoch, end))
    }

    /// Lets a shard that only this node can have be one of several copies from now on, although there are
    /// no others yet.
    fn share(&self, shard: ShardId) -> Result<MoveResponse, String> {
        let (holding, own) = {
            let node = self.node.read();
            (node.get(shard).cloned(), node.node)
        };
        let holding = holding.ok_or_else(|| format!("shard {} isn't on this node", shard.0))?;
        if !holding.copies.is_empty() {
            return Ok(MoveResponse::Done);
        }
        if let Some(given) = holding.given {
            return Err(format!("it is on its way to node {}", given.to));
        }
        let end = self.actors.stop(shard);
        end.ok_or("the shard has failed, so its node has to be restarted first")?;
        // The epochs of its frames so far are the first terms.
        let vote = Vote {
            term: holding.epoch,
            to: 0,
        };
        let members = Members {
            since: 0,
            copies: Copies::only(&[own]),
        };
        let identity = LogIdentity {
            shard,
            ..self.identity
        };
        let directory = vote_directory(self.node.dir()).map_err(StorageError::Io);
        let created = directory.and_then(|dir| VoteFile::create(dir, identity, vote, members));
        let changed = created.map_err(|e| e.to_string()).and_then(|_| {
            let changed = self.change(|node| {
                for holding in node.shards.iter_mut().filter(|h| h.shard == shard) {
                    holding.copies = vec![own];
                }
            });
            changed.map_err(|e| e.to_string())
        });
        // What is on the disk is not certain, so the shard can't start again here.
        changed.map_err(|e| format!("can't write the files, so restart the node: {e}"))?;
        self.open_copy(shard, false)?;
        Ok(MoveResponse::Done)
    }

    /// Deletes the copy of a shard if other nodes have them all by now.
    ///
    /// The vote stays, because this node may join again later. It also has to know then which leaders are
    /// too old to say so. As in [`Self::forget`], the entry in `NODE` goes last.
    fn drop_copy(&self, shard: ShardId) -> Result<(), Error> {
        let _guard = lock(&self.copies);
        let (holding, own) = {
            let node = self.node.read();
            (node.get(shard).cloned(), node.node)
        };
        let Some(holding) = holding.filter(|h| !h.copies.is_empty()) else {
            return Ok(());
        };
        // In this order. The other thread can only bring a new copy if there is none here, and tells
        // `Places` before that.
        let members = self.actors.places().members(shard);
        let Some(members) = members.filter(|m| !m.copies.has(own)) else {
            return Ok(());
        };
        eprintln!("the copy of shard {} isn't needed any more", shard.0);
        self.actors.stop_copy(shard);
        let dir = self.node.dir();
        let identity = LogIdentity {
            shard,
            ..self.identity
        };
        let vote = VoteFile::open(vote_directory(dir)?, identity, &holding.copies);
        let changed = match vote {
            Ok(mut vote) => vote.set_members(members),
            // The votes are forgotten. As in `VoteFile::join`, that is harmless.
            Err(StorageError::Corrupt(_)) => {
                let vote = Vote::default();
                VoteFile::create(vote_directory(dir)?, identity, vote, members).map(drop)
            }
            Err(e) => Err(e),
        };
        changed.map_err(|e| storage_error(dir, shard, e))?;
        self.delete(shard)?;
        self.change(|node| node.shards.retain(|h| h.shard != shard))?;
        Ok(())
    }

    /// Deletes the files of a shard that has arrived where it was given to. By now it may even have
    /// moved on from there.
    ///
    /// The files go first. As soon as `NODE` doesn't have the shard any more, the other thread may bring
    /// it back, and must not lose its new files.
    fn forget(&self, shard: ShardId, epoch: Epoch) {
        let is_done = |h: &Holding| h.shard == shard && h.epoch <= epoch && h.given.is_some();
        if !self.node.read().shards.iter().any(is_done) {
            return;
        }
        let deleted = self.delete(shard);
        if let Err(e) = deleted.and_then(|()| self.change(|node| node.remove(shard, epoch))) {
            eprintln!("can't delete the old files of shard {}: {e}", shard.0);
        }
    }

    /// Lets go of a shard that another node has with a higher epoch, although it was never given away
    /// here. So the files are from a backup. They stay, in case that somebody wants to look at them.
    fn drop_old_copy(&self, shard: ShardId, epoch: Epoch) {
        let is_old = |h: &Holding| {
            h.shard == shard && h.epoch < epoch && h.given.is_none() && h.copies.is_empty()
        };
        if !self.node.read().shards.iter().any(is_old) {
            return;
        }
        if let Err(e) = self.change(|node| node.remove(shard, epoch)) {
            eprintln!("can't write the file NODE: {e}");
        }
    }
}
