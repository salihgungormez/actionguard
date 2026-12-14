# Security policy — experimental local preparation

No production support or security certification is claimed. Do not deploy the prototype to untrusted public traffic before its explicit operational/security gates pass. CoreV1.1 scoped correctness acceptance is different from V1.2/deployment security acceptance.

Do not disclose secrets, request payloads or real customer data in public issues. Before the first public release the owner must choose and publish a private reporting contact and response policy. No contact address or support commitment has been invented. Remote publication is blocked until that decision is recorded.

Trust boundaries: PostgreSQL endpoint/admin/migrations, host OS account, private intention storage and operator credential configuration. Static backend tokens bind tenants/plans; they are not browser/user authentication. Remote database transport requires authenticated verify-full TLS in the service candidate; Unix sockets and explicitly designated private dev network are separate trusted cases. PQGO_DEBUG=1 is refused by the service before opening a connection. Embedded Go applications must enforce their own operator logging/transport policy.

Persistent identities/receipts must not be deleted to resolve uncertainty. Discovery/reconciliation never grants automatic replay. There is no process lease takeover, automatic refund, external effects or distributed quarantine. Review docs/LIMITATIONS.md and docs/OPERATIONS.md.

Dependency assessment: lib/pq1.12.3 remains pinned for Go1.23 compatibility. Four primary Go vulnerability records reviewed on12December2026 (GO-2026-6166,6170,6171,6172) are explicitly WITHDRAWN; search snippets calling them active were not adopted. That does not establish the absence of protocol-parser risks or replace a current govulncheck scan. See authoritative records at https://go.googlesource.com/vulndb/+/refs/heads/master/data/reports/GO-2026-6172.yaml and sibling IDs, and upstream https://github.com/lib/pq/blob/main/CHANGELOG.md . No active-vulnerability-free claim is made and no driver was silently replaced inside sealed references.
