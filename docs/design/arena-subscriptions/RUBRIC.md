# Rubric (picker and cross-judge only)

1. Compliance: every flow stays inside what each vendor's terms allow, per the research docs; nothing collects, stores or relays a Claude credential; one person per credential.
2. Security: credential exposure is minimal and explicit (where it lives, who can read it, how long); owner-only interaction is enforced, not assumed; revoke and expiry work.
3. Experience: connecting a vendor and starting a session on one's own subscription is simple; limits and expiry are clear to the user.
4. Fit and reader load: smallest coherent change to the built platform; one source of truth for agent credential modes; reuses grants, attach, egress-proxy.
5. Verifiability on kind without real vendor accounts: each guarantee maps to a check with fakes.
