def expected_native():
 names=[f'TestCoreCommitUncertainty/{a}/{p}/{cut}'for a in ['v1','v2']for p in ['direct','pairwise','indexed','adaptive']for cut in ['before_send','after_commit']]
 names += [f'TestCoreProcessRecovery/{a}'for a in ['v1','v2']]+[f'TestCoreCatalogFencing/{a}'for a in ['v1','v2']]+[f'TestCoreHTTPPostgres/{a}/{p}'for a in ['v1','v2']for p in ['direct','pairwise','indexed','adaptive']]
 names += [f'TestCoreNativeCancellation/{a}/{p}'for a in ['v1','v2']for p in ['direct','pairwise','indexed','adaptive']]
 names += [f'TestCorePendingQuarantine/{a}/{p}/{cut}'for a in ['v1','v2']for p in ['pairwise','indexed','adaptive']for cut in ['before_send','after_commit']]
 return names


def release_native():
 return expected_native()+[f'TestReleaseTLSPostgres/{a}/{p}'for a in ['v1','v2']for p in ['direct','pairwise','indexed','adaptive']]
