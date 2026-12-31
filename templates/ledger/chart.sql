-- The types of accounts. Change them to those of your business.
INSERT INTO account_types (type, kind, clearing, description) VALUES
    ('wallet', 'customer', false, 'What the customer can spend, which the company owes them'),
    ('cash', 'internal', false, 'Money at the bank or the payment provider'),
    ('fees', 'internal', false, 'What the company has earned'),
    ('losses', 'internal', false, 'Refunds and fraud that the company pays for'),
    ('holds', 'internal', true, 'Approved, but not captured or released yet'),
    ('transfers', 'internal', true, 'On the way from one customer to another');

-- One internal account of each type. Make them for each of your currencies.
INSERT INTO accounts (id, kind, type, owner, currency) VALUES
    ('0194d3c0-0000-7000-8000-000000000001', 'internal', 'cash', 'company', 'EUR'),
    ('0194d3c0-0000-7000-8000-000000000002', 'internal', 'fees', 'company', 'EUR'),
    ('0194d3c0-0000-7000-8000-000000000003', 'internal', 'losses', 'company', 'EUR'),
    ('0194d3c0-0000-7000-8000-000000000004', 'internal', 'holds', 'company', 'EUR'),
    ('0194d3c0-0000-7000-8000-000000000005', 'internal', 'transfers', 'company', 'EUR');
