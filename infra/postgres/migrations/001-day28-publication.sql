SELECT 'CREATE PUBLICATION day28_publication FOR TABLE crm.accounts, erp.orders, erp.credit_requests'
WHERE NOT EXISTS (
    SELECT FROM pg_publication WHERE pubname = 'day28_publication'
)
\gexec
