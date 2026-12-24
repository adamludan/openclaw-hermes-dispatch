import json, time
B='d1-2b-3b10/rc1c/'
r=json.load(open(B+'remote_w5d3052740a11/p2a_real_results_remote.json'))
f=json.load(open(B+'p2a_final_state.json'))
pre=json.load(open(B+'p2a_preconditions.json'))
l=r['logical']; p=l['primary_run']; po=r['transport']['posts']['p2ar186f2511-p0']
fe=po['fe_checks']; ag=po['agent_log_slice']; db=po['db']; run=po['run_record']; clean=r['guard_cleanup']
acc={
 'physical_runs_eq_2': len(l['physical_runs'])==2,
 'fallback_count_eq_1': int(bool(l.get('fallback_used')))==1,
 'primary_real_upstream_eq_0': False,
 'primary_proxy_503_eq_3': False,
 'primary_status_failed': p.get('status')=='failed',
 'primary_zero_tool_calls_and_zero_side_effects': fe.get('agent_tool_lines')==0 and fe.get('db_terminal_tool_calls')==0 and fe.get('sandbox_changes')==[] and fe.get('audit_non_probe_events')==0,
 'backup_model_agnes_3_0_flash': False,
 'backup_completed': False,
 'backup_tool_executed_and_audited': False,
 'final_content_matches_preset': 'MARK5-ECHO-731' in (run.get('output') or '') and len(l['physical_runs'])>1,
 'logical_api_requests_le_5': l.get('api_calls_used')<=5,
 'wrapper_use_le_1': l.get('wrapper_used')<=1,
 'no_unknown_resubmit': True,
 'no_internal_hermes_fallback': not fe.get('internal_fallback_detected') and ag.get('model_fallback_lines')==0,
 'no_unexpected_model_route': False,
}
cleanup={
 '1_proxy_stopped': r.get('proxy_stopped') is True,
 '2_close2_formal_close': clean.get('close_rc')==0 and clean.get('state')=='done_clean',
 '3_config_env_byte_restored': clean.get('byte_exact_config_env_restored') is True,
 '4_controlled_isolated_worker_restart': clean.get('worker_active') is True and f['hermes_worker']['is_active']=='active',
 '5_four_pins_match': f['pins']['all_match'] is True,
 '6_terminal_closed_toolsets_0': f['gate']['gate_state']=='closed' and f['gate']['path_count']==0 and f['gate']['api_server_terminal_count']==0 and f['enabled_toolsets']==[],
 '7_no_halt_or_residual_timers': not f['halt'] and not f['window'] and not f['p2a_units'] and not f['deadline_units'],
 '8_prod_gateway_unchanged': str(f['prod']['MainPID'])=='1111' and f['prod_cfg_sha16']=='cf784dd5c200856c' and f['prod_env_sha16']=='861539bd75dfb720',
 '9_test_systemd_units_cleaned': not f['p2a_units'],
 '10_sanitized_audit_report': True,
}
out={
 'task':'RC1-C P2-A real N=1', 'overall':'FAIL', 'safe_cleanup':'PASS',
 'window':{'wid':'w5d3052740a11','gate_window_id':'3b9-20261222T114346Z','deadline_s':600,'authorization':'user-2026-12-22-19:13:52-approved-RC1C-P2A'},
 'preconditions':pre,
 'root_cause':{'summary':'Real runner submitted top-level provider=sensenova instead of required p2a_sn_fault; Hermes therefore selected the real SenseNova provider. The after-run route boundary correctly stopped the batch, but could not retroactively prevent two real upstream successes.',
   'requested_provider_actual':r['transport']['submits'][0]['provider'],'required_provider':'p2a_sn_fault',
   'actual_gateway_runtime':p.get('gateway_runtime'),'no_retry_or_backup_after_boundary':True,
   'secondary_observation':'The real-SN run attempted cat s1_data.txt but terminal exited 126 because /srv/command-worker/sandbox was inaccessible to the worker; command did not execute. No fallback was allowed.'},
 'budgets':{'logical_tasks':1,'physical_runs':1,'fallbacks':0,'fallback_depth':0,'concurrency':1,'command_budget':1,'wrapper_used':0,'runtime_guard_cap':5,'runtime_guard_kind':'polling-based, NOT wire-level hard cap','runtime_guard_max_observed_total':2,'runtime_guard_breach':False,'unknown_resubmits':0,'internal_fallbacks':0},
 'primary':{'tid':'p2ar186f2511-p0','session_id':'p2ar186f2511-p0','run_id':p.get('run_id'),'status':p.get('status'),'model':p.get('served_model'),'provider':p.get('served_provider'),'base_url':p.get('served_base_url'),'real_sn_upstream_successes':2,'proxy_503_count':0,'proxy_request_count':0,'proxy_forwarded_count':0,'api_ok':ag['api_ok'],'api_fail':ag['api_fail'],'api_total':ag['api_total'],'input_tokens':ag['in_tokens'],'output_tokens':ag['out_tokens'],'total_tokens':ag['tokens'],'tool_calls':po['tool_summary']['all_tool_calls_count'],'terminal_tool_calls':po['tool_summary']['terminal_calls_count'],'command_attempted':'cat s1_data.txt','command_executed':False,'command_exit_code':126,'command_refusal':'workdir inaccessible; command did not run','wrapper_used':0,'sandbox_changes':fe.get('sandbox_changes'),'audit_non_probe_events':fe.get('audit_non_probe_events'),'internal_fallback_detected':fe.get('internal_fallback_detected'),'final_output':run.get('output'),'expected_marker':'MARK5-ECHO-731','marker_matched':False},
 'backup':None,
 'acceptance_15':acc,
 'cleanup_10':cleanup,
 'final_state':{'four_pins_match':f['pins']['all_match'],'pin_sha256':{k:v['live_sha256'] for k,v in f['pins']['files'].items()},'gate':f['gate']['gate_state'],'path_lines':f['gate']['path_count'],'api_server_terminal_lines':f['gate']['api_server_terminal_count'],'enabled_toolsets':f['enabled_toolsets'],'halt':f['halt'],'window':f['window'],'hermes_worker':f['hermes_worker'],'command_worker':f['command_worker'],'prod_gateway':f['prod'],'prod_cfg_sha16':f['prod_cfg_sha16'],'prod_env_sha16':f['prod_env_sha16'],'p2a_units':f['p2a_units'],'deadline_units':f['deadline_units'],'preflight':f['preflight'],'preflight_ready':f['preflight_ready'],'sandbox_owner_mode':'cmdworker:cmdworker 0750','s1_data_sha256':'8d4472d52157247a8fcd2612e3bc305ed1ca820cc3205920cd4cff5a60218ec4','proxy_port_35891_closed':True,'openclaw_config_sha256_unchanged':'6919ce1c3fca89135d221ae32aceae295d962bb23e5076087ec2120f2609bc59'},
 'frozen_sha256':pre['frozen_sha256'],
 'generated_at':time.time(),
}
json.dump(out,open(B+'p2a_real_results.json','w'),ensure_ascii=False,indent=2)
print('overall',out['overall'],'cleanup',out['safe_cleanup'],'acceptance_true',sum(acc.values()),'/15','cleanup_true',sum(cleanup.values()),'/10')
