BEGIN;
ALTER TABLE public.research
    ADD COLUMN IF NOT EXISTS "frozenAt" TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS "frozenIds" JSONB;

CREATE TABLE IF NOT EXISTS public.research_shares (
    "researchId"  UUID NOT NULL REFERENCES public.research(id) ON DELETE CASCADE,
    "userId"      UUID NOT NULL REFERENCES public.users(id) ON DELETE CASCADE,
    "createdAt"   TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY ("researchId", "userId")
);
CREATE INDEX IF NOT EXISTS "IDX_research_shares_userId" ON public.research_shares ("userId");
COMMIT;
