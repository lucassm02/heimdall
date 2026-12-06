-- Consecutive failed console sign-ins, the lockout they earn and the optional wipe threshold.
ALTER TABLE console_password ADD COLUMN failed_attempts INTEGER NOT NULL DEFAULT 0;
ALTER TABLE console_password ADD COLUMN locked_until TEXT;
ALTER TABLE console_password ADD COLUMN wipe_after INTEGER CHECK (wipe_after IS NULL OR wipe_after BETWEEN 5 AND 100);
-- A reminder shown on the sign-in screen; never the password itself.
ALTER TABLE console_password ADD COLUMN hint TEXT CHECK (hint IS NULL OR length(hint) BETWEEN 1 AND 100);
-- Tokens issued by password sign-in, so a password change can end those sessions only.
ALTER TABLE auth_tokens ADD COLUMN console INTEGER NOT NULL DEFAULT 0 CHECK (console IN (0, 1));
