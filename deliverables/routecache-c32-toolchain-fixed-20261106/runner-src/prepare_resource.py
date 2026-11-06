"""Fresh unchanged-root admission using the independent actual-600s forecast."""
import json
import run

def main():
    m=run.retained();g=m.graph('P');forecast=run.read(run.SUITE/'reporting/forecast-audit.json')
    if not forecast['admitted']:raise RuntimeError('Independent forecast rejected')
    stock=m.run.inventory(run.roots(m));run.save(run.SUITE/'stock-preparation.json',stock)
    charged=g.bench.charged()
    projected=forecast['complete_pair_worst_new_bytes']
    verdict=m.run.check(logical_bytes=stock['logical_bytes'],allocated_bytes=stock['allocated_bytes'],projected_bytes=projected,
        available_memory_bytes=m.run.psutil.virtual_memory().available,free_disk_bytes=m.run.psutil.disk_usage(run.BASE.anchor).free,
        charged_seconds=charged,reserved_seconds=run.CHARGE*2+14640+1000,candidate_slots_consumed=2,candidate_slot=3)
    if stock['errors']:verdict['failures'].append('inventory_errors')
    verdict['admitted']=not verdict['failures']
    record={'root_admitted':verdict['admitted'],'scope':run.SCOPE,'charged_before':charged,'protected_seconds':14640,'c64_reserved_seconds':1000,
        'reserved_seconds':run.CHARGE*2,'forecast_bytes_by_arm':[projected,forecast['arms'][1]['active_conservative_bytes']+forecast['report_and_metadata_reserve_bytes']+forecast['archive_transient']['bytes']],
        'active_arm_bound_bytes':[a['active_conservative_bytes'] for a in forecast['arms']],
        'at_utc':run.utc(),'stock_path':str(run.SUITE/'stock-preparation.json'),'forecast_path':str(run.SUITE/'reporting/forecast-audit.json'),
        'forecast_sha256':run.sha(run.SUITE/'reporting/forecast-audit.json'),'verdict':verdict,'real_root_count':len(stock['roots']),
        'lifecycle':{'startup':180,'native':780,'issue':600,'grace':120,'export':60,'cleanup':330,'total':1290,'charged_per_arm':1300},
        'no_external_archive_authorization_used':True,'MC_intervention':False}
    run.save(run.HERE/'resource-admission.json',record)
    print(json.dumps({k:record[k] for k in ('root_admitted','charged_before','reserved_seconds','forecast_bytes_by_arm','active_arm_bound_bytes')}))
    if not verdict['admitted']:raise RuntimeError(verdict['failures'])
if __name__=='__main__':main()
