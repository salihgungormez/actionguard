module actionguard.dev/experimental-core

go 1.23.0

require (
 actionguard.dev/actionguard v0.0.0
 actionguard.dev/recovery v0.0.0
 github.com/lib/pq v1.12.3
)
replace actionguard.dev/actionguard => ./references/native
replace actionguard.dev/recovery => ./recovery
