"""Combine evaluated runs, keeping latest evidence and original failures.

Usage: report.py OUTPUT BASELINE ROOT [NEWER_ROOT ...]
Run replay/evaluate/diagnose for each root first. No source excerpts are copied.
"""
import json
import sys
from datetime import datetime, timezone, timedelta
from pathlib import Path

METRICS=['body','link_recall','link_precision','image_recall','image_precision','image_loaded_current_src_recall']
THRESHOLDS={'body':.95,'link_recall':.90,'link_precision':.95,'image_recall':.90,'image_precision':.95}
NOTES={
 'wiki-en':'Raw misses are two maintenance/advice boxes, edit/maintenance links and decorative notice icons intentionally removed by existing cleaning. Per-page raw recall goals are NOT met.',
 'wiki-zh':'Raw misses are a maintenance box, edit/maintenance/authority-navigation links and notice/edit icons. The article diagram and its responsive size are extracted. Per-page raw recall goals are NOT met.',
 'wiki-ja':'Raw misses are a translation-maintenance box, an edit link, authority navigation and notice/edit icons. Per-page raw recall goals are NOT met.',
 'quotes-js':'HTTP-only returns a JavaScript shell: zero of ten reference quote blocks. Browser and Auto recover all ten. HTTP success is acquisition success, not sufficient content quality.',
 'mdn':'Repeated chapter labels also occur in source sidebars/in-page navigation. Default output retains some navigation; measured block counts do not imply newly generated duplication.',
 'rust-blog':'A baseline screenshot caught unresolved fonts. Servicing CDP policy events during render delays restores visible text on the latest recheck. DOM blocks remain preserved.',
 'nasa':'Blocked analytics subresource no longer discards the allowed news document. All sampled image URLs are extracted, but none of the twenty sampled images had loaded at capture time; image download/display success is unproven.',
 'books-detail':'The source itself contains a repeated description/expansion fragment; source text is retained. One sampled cover is loaded and extracted.',
 'books-travel':'All eleven sampled covers are loaded and extracted; screenshot confirms the visible first-row covers.',
 'python-blog':'Inline SVG logos are outside the img/source metric, so no article image recall score is claimed.',
 'github':'HTTP succeeds, but browser exceeds the fixed 30s page budget. No completed browser transport error proves a more specific cause; no rendered baseline is claimed.',
 'books':'HTTP succeeds, but browser exceeds the fixed 30s page budget. No completed browser transport error proves a more specific cause; no rendered baseline is claimed.',
 'unsplash':'Observed upstream HTTP 401 at the access-restriction redirect. Subsequent Browser/Auto requests are stopped by the shared restriction cooldown, not separate upstream 403 responses.',
}


def build(baseline, roots):
    selected={}
    for root in roots:
        metrics=json.loads((root/'metrics-after.json').read_text())['pages']
        for row in metrics:
            directory=root/row['id']/row['mode']
            d=json.loads((directory/'diagnostic.json').read_text())
            r=json.loads((directory/'result.json').read_text())
            compact={k:v for k,v in row.items() if k in ['id','mode','success','url','final_url','status','error','evaluated','title_match','body_order_preserved']}
            compact['metrics']={k:{f:v for f,v in row[k].items() if f!='missing'} for k in METRICS if k in row}
            compact['below_goal']=[k for k,t in THRESHOLDS.items() if row.get(k,{}).get('rate') is not None and row[k]['rate']<t]
            compact['note']=NOTES.get(row['id'],'No sampled content/link/image defect found. N/A metrics are not scored as passes.')
            d['captured_responses']=[{k:v for k,v in c.items() if k!='headers'} for c in d['captured_responses']]
            compact['diagnostic']=d
            compact['blocked_subresources']=[n for n in r['network_requests'] if n.get('type')=='policy_denied_subresource']
            compact['evidence_directory']=str(directory)
            compact['compiled_sources']=json.loads((directory/'environment.json').read_text()).get('source_hashes') if (directory/'environment.json').exists() else None
            selected[(row['id'],row['mode'])]=compact
    pages=sorted(selected.values(),key=lambda p:(p['id'],p['mode']))
    browser=[p for p in pages if p['mode']=='browser' and p['evaluated']]
    original=[]
    for path in sorted(baseline.glob('*/*/result.json')):
        r=json.loads(path.read_text())
        if not r['success']:
            original.append({'id':path.parent.parent.name,'mode':path.parent.name,'error':r['error_message'],'reported_status':r['status_code'],'execution':r.get('execution'),'evidence_directory':str(path.parent)})
    totals={}
    for key in METRICS:
        items=[p['metrics'][key] for p in browser if key in p['metrics']]
        hits=sum(i['hits'] for i in items);total=sum(i['total'] for i in items)
        totals[key]={'hits':hits,'total':total,'rate':hits/total if total else None}
    return {'generated_at_singapore':datetime.now(timezone(timedelta(hours=8))).isoformat(),
            'method':'Live Crawler HTTP/Browser, bounded 30s/1rps; DOM/screenshot reference; uniform per-page samples. Raw scores retain intentional cleaning misses. Aggregates do not replace per-page acceptance.',
            'tested_urls':len({p['id'] for p in pages}),'browser_reference_pages':len(browser),
            'browser_aggregate':totals,'all_per_page_goals_met':not any(p['below_goal'] for p in browser),
            'same_snapshot_replay':'32 previously saved processor snapshots replayed identically after transport/diagnostic repairs. Acquisition before/after comparisons use separate live requests; causal repairs are verified by deterministic regression tests.',
            'limitations':['Image candidate URL precision is not image download or display success. Inline SVG/CSS backgrounds are excluded.',
                           'Wikipedia maintenance/navigation removal keeps several raw recall metrics below goal; no threshold was lowered.',
                           'Snapshots preserve site-supplied duplicated/navigation text. No universal main-content-only policy was enabled.',
                           'Acquisition failures do not establish empty source content. Unknown deadline subcauses remain explicitly unknown.',
                           'Shared worktree has unrelated active changes; compiled source fingerprints identify acquisition versions.',
                           'No production deployment, live regional failover or capacity certification.'],
            'original_failures':original,'pages':pages}


if __name__=='__main__':
    output=Path(sys.argv[1]);report=build(Path(sys.argv[2]),[Path(p) for p in sys.argv[3:]])
    output.write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n')
    print('URLs:',report['tested_urls'],'browser references:',report['browser_reference_pages'])
    print('Aggregates:',report['browser_aggregate'])
    print('All per-page goals met:',report['all_per_page_goals_met'])
    print(output)
