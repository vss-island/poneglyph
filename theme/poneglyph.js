// Small additions to what mdBook does. Every page is complete without them.
(() => {
    "use strict";

    // The symbol leads to the first page.
    const sidebar = document.querySelector("mdbook-sidebar-scrollbox");
    if (sidebar) {
        const brand = document.createElement("a");
        brand.className = "brand";
        brand.href = path_to_root + "index.html";
        const symbol = document.createElement("img");
        symbol.src = path_to_root + "images/symbol.svg";
        symbol.alt = "";
        brand.append(symbol, "Poneglyph");
        sidebar.prepend(brand);
    }

    // Shows what a statement answers together with it.
    for (const answer of document.querySelectorAll("pre > code.language-text")) {
        const block = answer.parentElement;
        const before = block.previousElementSibling;
        if (before?.querySelector(":scope > code.language-sql, :scope > code.language-sh")) {
            before.classList.add("answered");
            block.classList.add("answer");
            block.classList.toggle("failed", answer.textContent.startsWith("ERROR:"));
        }
    }

    for (const cell of document.querySelectorAll("main td")) {
        const kind = { Yes: "yes", Mostly: "partly", Partly: "partly", No: "no" }[cell.textContent];
        if (kind) cell.classList.add(kind);
    }

    // A box that hides the rows of a table without the words in it.
    for (const area of document.querySelectorAll(".filterable")) {
        const rows = [...area.querySelectorAll("tbody tr")];
        const input = document.createElement("input");
        input.type = "search";
        input.placeholder = area.dataset.label;
        input.setAttribute("aria-label", area.dataset.label);
        const count = document.createElement("span");
        count.setAttribute("role", "status");
        const show = () => {
            const words = input.value.toLowerCase().split(/\s+/).filter(Boolean);
            let shown = 0;
            for (const row of rows) {
                const text = row.textContent.toLowerCase();
                row.hidden = !words.every((word) => text.includes(word));
                if (!row.hidden) shown += 1;
            }
            count.textContent = shown === rows.length ? `${shown} entries` : `${shown} of ${rows.length}`;
        };
        input.addEventListener("input", show);
        // mdBook has shortcuts for single letters.
        input.addEventListener("keydown", (event) => event.stopPropagation());
        const filter = document.createElement("div");
        filter.className = "filter";
        filter.append(input, count);
        area.prepend(filter);
        show();
    }
})();
