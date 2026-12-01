SELECT 'CREATE DATABASE stage_adventureworks' WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'stage_adventureworks')
\gexec
