BEGIN;
-- Only accounts predating the verification columns qualify for the legacy backfill.
LOCK TABLE public.users IN ACCESS EXCLUSIVE MODE;
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = 'public' AND table_name = 'users'
          AND column_name IN ('verifyTokenHash', 'verifyTokenExpiresAt')
    ) THEN
        UPDATE public.users SET "emailVerified" = TRUE WHERE "emailVerified" = FALSE;
    END IF;
END $$;

ALTER TABLE public.users
    ADD COLUMN IF NOT EXISTS "verifyTokenHash" VARCHAR,
    ADD COLUMN IF NOT EXISTS "verifyTokenExpiresAt" TIMESTAMPTZ;
COMMIT;
