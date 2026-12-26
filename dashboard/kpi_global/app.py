"""Dashboard Streamlit du livrable 2. Lecture seule des copies Parquet."""
from pathlib import Path
from html import escape

def fmt(x):
    return f"{int(x):,}".replace(",", " ")

def pct(f,n):
    return (f"{100*f/n:.4f}" if n else "0").replace(".",",")+" %"

def load(folder):
    import pyarrow.parquet as pq
    def read(key):
        files = sorted(folder.glob(key+"_*.parquet"))
        if not files: raise ValueError("Fichiers absents pour "+key)
        return [r for p in files for r in pq.read_table(p).to_pylist()]
    g,=read('global')
    n,d,f=[int(g[k]) for k in ('observations','disques_distincts','observations_avec_panne')]
    def rows(key,field):
        return [(str(r[field]),int(r['observations']),int(r['disques_distincts']),int(r['observations_avec_panne'])) for r in read(key)]
    days=sorted(rows('par_jour','date'))
    models=rows('par_modele','modele')
    for dataset in (days,models):
        if len({r[0] for r in dataset})!=len(dataset) or sum(r[1] for r in dataset)!=n or sum(r[3] for r in dataset)!=f:
            raise ValueError("Les totaux des fichiers ne concordent pas.")
    if [r[0] for r in days]!=['2025-10-01','2025-11-01','2025-12-01'] or n<=0:
        raise ValueError("Vérifie la campagne sélectionnée.")
    return n,d,len(models),f,days,[r for r in models if r[3]>0]

STYLE="""<style>
.cp{--ink:#102f50;--muted:#506882;--blue:#2261ba;--line:#dce6f0;font:15px/1.45 system-ui,sans-serif;color:var(--ink);background:#f2f6fb;padding:clamp(12px,3vw,38px);max-width:1300px;margin:auto;border-radius:18px;font-variant-numeric:tabular-nums}
.cp *{box-sizing:border-box}.cp .banner{background:#102e50;color:white;padding:25px 28px;border-radius:16px;border-bottom:5px solid #29b9b1}
.cp .banner small{color:#99e0dc;letter-spacing:2px;font-weight:700}.cp .title{font-size:clamp(23px,3vw,34px);font-weight:750;letter-spacing:-1px;margin:7px 0}.cp .banner div:last-child{color:#d1e2f5}
.cp .grid{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:12px;margin:18px 0}
.cp .tile,.cp .box{background:white;border:1px solid var(--line);border-radius:14px;padding:18px;box-shadow:0 2px 4px #1a385508}
.cp .tile{display:flex;flex-direction:column;justify-content:space-between;gap:8px;font-size:14px;color:var(--muted)}
.cp .tile b{font-size:clamp(21px,2.4vw,32px);letter-spacing:-.7px;color:var(--ink);white-space:nowrap}
.cp .tile:nth-child(4) b{color:#00796e}.cp .tile:nth-child(5) b,.cp .tile:nth-child(6) b{color:#b64526}
.cp .box{margin-top:18px;padding:clamp(12px,2.3vw,26px)}
.cp .heading{font-size:21px;font-weight:730;letter-spacing:-.4px}.cp .note{font-size:14px;color:var(--muted);margin:6px 0 12px}
.cp .scroll{overflow:auto}.cp table{width:100%;border-collapse:collapse;white-space:nowrap;font-size:14px;color:var(--ink);margin:0}
.cp td,.cp th{padding:10px 12px;text-align:right;border:0;border-bottom:1px solid var(--line);background:transparent}
.cp th{color:var(--muted);font-size:13px;background:#f5f8fc}.cp td:first-child,.cp th:first-child{text-align:left;font-weight:600}
.cp tr:hover td{background:#eff7ff}.cp .bar{display:flex;align-items:center;gap:12px;min-width:140px}
.cp .rail{flex:1;background:#e9eff6;border-radius:5px;overflow:hidden;height:12px}
.cp .fill{height:100%;background:#2868c8;border-radius:5px}.cp .bar b{min-width:23px}
.cp .callout{border-left:3px solid #0d918b;padding:9px 14px;background:#eef9f7;margin-top:16px}
.cp .test{border:1px dashed #809ab8;box-shadow:none}.cp .foot{font-size:13px;color:var(--muted);margin-top:16px}
@media(max-width:830px){.cp .grid{grid-template-columns:repeat(2,minmax(0,1fr))}.cp .tile{padding:12px}.cp table{font-size:13px}.cp .banner{padding:18px}}
@media print{.cp{padding:0;print-color-adjust:exact;-webkit-print-color-adjust:exact}.cp .box,.cp tr{break-inside:avoid}.cp td,.cp th{padding:5px}.cp .grid{grid-template-columns:repeat(4,1fr)}}
</style>"""

def render(n,d,m,f,days,models,source):
    models=sorted(models,key=lambda r:(-r[3],r[0]))
    def table(label,rows):
        peak=max([r[3] for r in rows]+[1])
        content=''
        for name,total,drives,count in rows:
            content+=f'<tr><td>{escape(name)}</td><td>{fmt(total)}</td><td>{fmt(drives)}</td><td><div class="bar"><div class="rail"><div class="fill" style="width:{100*count/peak:.3f}%;background:{"#0a8984" if count==peak else "#2868c8"}"></div></div><b>{count}</b></div></td></tr>'
        return f'<div class="scroll"><table><thead><tr><th>{label}</th><th>Observations</th><th>Disques distincts</th><th>Pannes observées</th></tr></thead><tbody>{content}</tbody></table></div>'
    cards=[('Observations',fmt(n)),('Disques distincts',fmt(d)),('Modèles de disques',fmt(m)),('Observations sans panne',fmt(n-f)),('Pannes enregistrées',fmt(f)),('Taux par observation',pct(f,n)),('Modèles avec panne',fmt(len(models))),('Pannes par jour étudié',f'{f/len(days):.2f}'.replace('.',','))]
    tiles=''.join(f'<div class="tile">{k}<b>{v}</b></div>' for k,v in cards)
    dated=[(label,*row[1:]) for label,row in zip(['1ᵉʳ octobre 2025','1ᵉʳ novembre 2025','1ᵉʳ décembre 2025'],days)]
    top=max(dated,key=lambda x:x[3])
    msg=f"Le {top[0]} concentre {top[3]} des {f} pannes observées, soit {100*top[3]/f:.1f} % du total.".replace('.',',',1) if f else 'Aucune panne enregistrée.'
    return STYLE+f"""<div class="cp"><div class="banner"><small>CLOUDPREDICT AI &nbsp; / &nbsp; LIVRABLE 2</small><div class="title">Fiabilité du parc de disques</div><div>Backblaze Drive Stats · Trois journées du 4ᵉ trimestre 2025</div></div>
<div class="grid">{tiles}</div>
<div class="box"><div class="heading">Pannes par journée</div><div class="note">Chaque barre représente le nombre de pannes sur une seule journée. Un disque peut figurer à plusieurs dates.</div>
{table('Date',dated)}<div class="callout">{msg}</div></div>
<div class="box"><div class="heading">Modèles ayant enregistré une panne</div><div class="note">{len(models)} modèles sur {m} · Classement par nombre de pannes. Les volumes observés varient selon le modèle.</div>
{table('Modèle',models)}</div>
<div class="box test"><div class="heading">Test d’intégration du 1ᵉʳ octobre</div><div class="note">Exécution indépendante, exclue des totaux ci-dessus. Résultats repris de la capture du test.</div>{table('Date',[('1ᵉʳ octobre 2025',1110,1000,0)])}</div>
<div class="foot">{escape(source)} · Le taux de panne est calculé par observation. La moyenne porte sur les trois dates étudiées.</div></div>"""

if __name__=='__main__':
    import streamlit as st
    import sys
    st.set_page_config(page_title='CloudPredict AI · Fiabilité',layout='wide')
    folder=Path(sys.argv[1]) if len(sys.argv)>1 else Path(__file__).resolve().parent/'data'
    try:
        values=load(folder)
    except Exception as exc:
        st.error(f"Lecture impossible dans {folder} — {exc}")
        st.stop()
    st.html(render(*values,source='Campagne principale · Spark SQL, fichiers Parquet locaux'))
