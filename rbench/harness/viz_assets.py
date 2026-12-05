"""CSS and JS of the charts in report.html (inline SVG, no library, no network).

The JS reads the payload of `viz.payload` from <script id="viz-data"> and
draws: the scoreboard and support matrix (overview), recall@10 against QPS
(log QPS axis), bars of one headline metric with min-max whiskers, and the
place grid. Every chart follows the page's category, workload and deployment
filters and its grouping (one primary category per system), keeps each
system's colour and marker (`systems[].slot`, `shape`), draws embedded systems
in their own panels with hollow marks, carries the one-line scale and host
pill, and has a table twin under it.
"""

# Categorical slots: the validated reference palette without amber, in an
# order that passes the adjacent-pair checks in light and dark. States: tinted
# fills with dark (light: light) text, at least 6.6:1 in both themes; the text
# label and its icon carry the state, never the colour alone. Places: one blue
# ramp, darker is better.
VIZ_CSS = """
:root{--surface:#fcfcfb;--ink:#0b0b0b;--ink2:#52514e;--muted:#6b6a66;--grid:#e1e0d9;--axis:#c3c2b7;
--s1:#2a78d6;--s2:#eb6834;--s3:#1baf7a;--s4:#6250d6;--s5:#e87ba4;--s6:#008300;--s7:#e34948;
--n-bg:#dcefd9;--n-fg:#1d5a1d;--n-ac:#0ca30c;--c-bg:#dbe8fa;--c-fg:#174a8b;--c-ac:#2a78d6;--e-bg:#fbe8bf;--e-fg:#6b4a00;--e-ac:#eda100;
--r-bg:#f8d7d6;--r-fg:#8f1d1c;--r-ac:#d03b3b;--u-bg:#ebeae6;--u-fg:#52514e;--o-fg:#6b6a66;
--q1:#184f95;--q2:#256abf;--q3:#3987e5;--q4:#6da7ec;--q5:#9ec5f4;--q6:#cde2fb}
@media (prefers-color-scheme: dark){:root:not([data-theme="light"]){--surface:#1a1a19;--ink:#f0efec;--ink2:#c3c2b7;--muted:#9c9a94;
--grid:#2c2c2a;--axis:#383835;--s1:#3987e5;--s2:#d95926;--s3:#199e70;--s4:#9085e9;--s5:#d55181;--s6:#008300;--s7:#e66767;
--n-bg:#203a22;--n-fg:#b5e0b1;--c-bg:#1c3252;--c-fg:#b9d3f6;--e-bg:#3e3214;--e-fg:#f3d28a;--r-bg:#4b2020;--r-fg:#f4b9b8;
--u-bg:#2e2e2c;--u-fg:#c3c2b7;--o-fg:#9c9a94}}
:root[data-theme="dark"]{--surface:#1a1a19;--ink:#f0efec;--ink2:#c3c2b7;--muted:#9c9a94;--grid:#2c2c2a;--axis:#383835;
--s1:#3987e5;--s2:#d95926;--s3:#199e70;--s4:#9085e9;--s5:#d55181;--s6:#008300;--s7:#e66767;
--n-bg:#203a22;--n-fg:#b5e0b1;--c-bg:#1c3252;--c-fg:#b9d3f6;--e-bg:#3e3214;--e-fg:#f3d28a;--r-bg:#4b2020;--r-fg:#f4b9b8;
--u-bg:#2e2e2c;--u-fg:#c3c2b7;--o-fg:#9c9a94}
.viz{margin:8px 0 18px}
.fig{background:var(--surface);border:1px solid var(--line);border-radius:8px;padding:10px 12px;margin:10px 0;min-width:0}
.fig h3{font-size:14px;margin:2px 0 4px}
.fig .sub{color:var(--ink2);font-size:12px;margin:0 0 6px}
.fig select{max-width:100%;background:var(--head);color:var(--fg);border:1px solid var(--line);border-radius:4px;padding:2px 6px;font-size:12px}
.fig label.opt{margin-left:10px;font-size:12px;white-space:nowrap}
.panels{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(100%,460px),1fr));gap:10px}
.panel{min-width:0}
.panel h4,.fig h4{font-size:12.5px;margin:8px 0 2px;color:var(--ink2)}
.legend{display:flex;flex-wrap:wrap;gap:2px 12px;margin:4px 0;font-size:12px;color:var(--ink2);list-style:none;padding:0}
.legend svg{vertical-align:-2px;margin-right:4px}
svg.chart{display:block;width:100%;height:auto;overflow:visible}
svg.chart text{fill:var(--muted);font:11px system-ui,-apple-system,"Segoe UI",sans-serif}
svg.chart text.lbl{fill:var(--ink2)}
svg.chart text.val{fill:var(--ink)}
svg.chart .gridl{stroke:var(--grid);stroke-width:1}
svg.chart .axisl{stroke:var(--axis);stroke-width:1}
svg.chart .hit{fill:transparent;cursor:default}
svg.chart .hit:focus{outline:none;stroke:var(--ink);stroke-width:1}
.vizgrid{border-collapse:separate;border-spacing:2px;font-size:12px}
.vizgrid th,.vizgrid td{padding:3px 6px;text-align:center;white-space:nowrap;border-radius:3px}
.vizgrid th{background:var(--head);font-weight:600;white-space:normal;max-width:9.5em;min-width:4.5em;vertical-align:bottom;line-height:1.25}
.vizgrid th.sort{cursor:pointer}.vizgrid th.sort:hover{text-decoration:underline}
.vizgrid td.sys,.vizgrid th.sys{text-align:left;background:transparent;font-weight:600;max-width:none}
.vizgrid a.st{display:block;text-decoration:none;color:inherit}
.st{border-left:3px solid transparent}
.st-native{background:var(--n-bg);color:var(--n-fg);border-left-color:var(--n-ac)}
.st-client-side{background:var(--c-bg);color:var(--c-fg);border-left-color:var(--c-ac)}
.st-emulated{background:var(--e-bg);color:var(--e-fg);border-left-color:var(--e-ac)}
.st-wrong,.st-error{background:var(--r-bg);color:var(--r-fg);border-left-color:var(--r-ac);font-weight:600}
.st-error{background-image:repeating-linear-gradient(135deg,transparent 0 5px,rgba(208,59,59,.16) 5px 7px)}
.st-not-supported{background:var(--u-bg);color:var(--u-fg)}
.st-out-of-scope{background:transparent;color:var(--o-fg);font-style:italic}
.pl{color:#ffffff}.pl1{background:var(--q1)}.pl2{background:var(--q2)}.pl3{background:var(--q3);color:#0b0b0b}.pl4{background:var(--q4);color:#0b0b0b}
.pl5{background:var(--q5);color:#0b0b0b}.pl6{background:var(--q6);color:#0b0b0b}.plx{color:var(--muted);font-style:italic}
.pl small{opacity:.85;margin-left:4px}
details.twin{margin-top:6px;font-size:12px}details.twin summary{cursor:pointer;color:var(--accent)}
details.twin table{margin-top:6px}
.scroll{overflow-x:auto}
#tip{position:fixed;z-index:10;pointer-events:none;background:var(--ink);color:var(--surface);font-size:12px;line-height:1.4;
padding:6px 8px;border-radius:6px;white-space:pre-wrap;max-width:min(92vw,440px);display:none}
@media (max-width:600px){.fig{padding:8px}.vizgrid{font-size:11px}}
"""

VIZ_JS = r"""
(function(){
  var D=JSON.parse(document.getElementById('viz-data').textContent);
  var SYS={};D.systems.forEach(function(s){SYS[s.name]=s;});
  var NS='http://www.w3.org/2000/svg';
  var tip=document.getElementById('tip');
  var state={};  // per chart: selected option, toggles, sort
  var ICON={'wrong':'✕ ','error':'⚠ ','not supported':'— ','out of scope':'','native':'','client-side':'','emulated':''};

  // ---- helpers -------------------------------------------------------------
  function el(tag,attrs,text){var e=document.createElement(tag);for(var k in attrs||{})e.setAttribute(k,attrs[k]);if(text!=null)e.textContent=text;return e;}
  function sv(tag,attrs,text){var e=document.createElementNS(NS,tag);for(var k in attrs||{})e.setAttribute(k,attrs[k]);if(text!=null)e.textContent=text;return e;}
  function fmt(v){if(v==null||isNaN(v))return '';var a=Math.abs(v);
    if(a>=100)return Math.round(v).toLocaleString('en-US');if(Number.isInteger(v))return String(v);if(a>=1)return v.toFixed(2);return Number(v.toPrecision(3)).toString();}
  function color(s){return 'var(--s'+SYS[s].slot+')';}
  function marker(s,x,y,r){
    var sh=SYS[s].shape,c=color(s),hollow=SYS[s].deployment==='embedded',e;
    if(sh==='circle')e=sv('circle',{cx:x,cy:y,r:r});
    else if(sh==='square')e=sv('rect',{x:x-r*0.9,y:y-r*0.9,width:1.8*r,height:1.8*r,rx:1});
    else if(sh==='triangle')e=sv('path',{d:'M'+x+' '+(y-r*1.15)+'L'+(x+r*1.1)+' '+(y+r*0.8)+'L'+(x-r*1.1)+' '+(y+r*0.8)+'Z'});
    else e=sv('path',{d:'M'+x+' '+(y-r*1.2)+'L'+(x+r*1.2)+' '+y+'L'+x+' '+(y+r*1.2)+'L'+(x-r*1.2)+' '+y+'Z'});
    e.setAttribute('style',hollow?'fill:var(--surface);stroke:'+c+';stroke-width:2':'fill:'+c+';stroke:var(--surface);stroke-width:1.5');
    return e;}
  function swatch(s){var g=sv('svg',{width:14,height:14,viewBox:'0 0 14 14','aria-hidden':'true'});g.appendChild(marker(s,7,7,4.5));return g;}
  function tag(s){var c=SYS[s].categories;return el('span',{'class':'tag',title:c.join(', ')},SYS[s].primary+(c.length>1?' +'+(c.length-1):''));}
  function name(s,withTag){var f=document.createDocumentFragment();f.appendChild(swatch(s));f.appendChild(document.createTextNode(' '+SYS[s].label));if(withTag)f.appendChild(tag(s));return f;}
  function legend(names){var ul=el('ul',{'class':'legend'});names.forEach(function(n){var li=el('li');li.appendChild(name(n,true));ul.appendChild(li);});return ul;}
  function hit(node,text){node.setAttribute('class','hit');node.setAttribute('data-tip',text);node.setAttribute('tabindex','0');return node;}
  function host(){var d=el('div'),src=document.getElementById('hostpill');[].slice.call(src.children).forEach(function(h){d.appendChild(h.cloneNode(true));});return d;}
  function twin(head,rows,label){
    var d=el('details',{'class':'twin'});d.appendChild(el('summary',{},label||'Show table'));
    var w=el('div',{'class':'scroll'}),t=el('table'),tr=el('tr');head.forEach(function(h){tr.appendChild(el('th',{},h));});
    var th=el('thead');th.appendChild(tr);t.appendChild(th);var tb=el('tbody');
    rows.forEach(function(r){var x=el('tr');if(r.id)x.id=r.id;r.forEach(function(c,i){x.appendChild(el('td',i>0&&typeof c==='number'?{'class':'num'}:{},typeof c==='number'?fmt(c):c));});tb.appendChild(x);});
    t.appendChild(tb);w.appendChild(t);d.appendChild(w);return d;}
  function figure(title,sub){var f=el('div',{'class':'fig'});f.appendChild(host());f.appendChild(el('h3',{},title));if(sub)f.appendChild(el('p',{'class':'sub'},sub));return f;}
  function toggle(f,key,text){var lg=el('label',{'class':'opt'}),cb=el('input',{type:'checkbox'});cb.checked=!!state[key];
    cb.addEventListener('change',function(){state[key]=cb.checked;render();});lg.appendChild(cb);lg.appendChild(document.createTextNode(' '+text));f.appendChild(lg);}
  function heat(v){return v.of<=1?1:1+Math.round((v.place-1)/(v.of-1)*5);}

  // ---- filters (the page's controls) ---------------------------------------
  function checked(key){return [].slice.call(document.querySelectorAll('input[data-filter="'+key+'"]:checked')).map(function(i){return i.value;});}
  function anyIn(a,b){for(var i=0;i<a.length;i++)if(b.indexOf(a[i])>=0)return true;return false;}
  function visible(){
    var cats=checked('categories'),wls=checked('workload'),deps=checked('deployment'),q=(document.getElementById('q').value||'').toLowerCase();
    if(!D.systems.some(function(s){return s.label.toLowerCase().indexOf(q)>=0;}))q='';  // a series search does not empty the charts
    var out={};D.systems.forEach(function(s){
      if(anyIn(s.categories,cats)&&anyIn(s.workload,wls)&&deps.indexOf(s.deployment)>=0&&(!q||s.label.toLowerCase().indexOf(q)>=0))out[s.name]=true;});
    return out;}
  // Panels: embedded systems always apart (never ranked with servers); by
  // default all client-server systems together. Grouping by category uses
  // each system's one primary category, so no system is drawn twice.
  function panels(names){
    var by=document.getElementById('group').value,out=[];
    ['server','embedded'].forEach(function(cls){
      var ns=names.filter(function(n){return SYS[n].deployment===cls;});if(!ns.length)return;
      var pre=cls==='embedded'?'Embedded class (in-process, no network hop)':'Client-server';
      if(by==='none'||by==='deployment'){out.push({title:pre,names:ns});return;}
      var key=function(n){return by==='categories'?SYS[n].primary:SYS[n][by][0];};
      var gs=[];ns.forEach(function(n){if(gs.indexOf(key(n))<0)gs.push(key(n));});
      gs.sort().forEach(function(g){out.push({title:pre+' · '+g,names:ns.filter(function(n){return key(n)===g;})});});});
    return out;}
  function order(vis){return D.systems.map(function(s){return s.name;}).filter(function(n){return vis[n];});}

  // ---- scoreboard ----------------------------------------------------------
  function scoreboard(root,vis){
    var cols=[];Object.keys(D.measures).forEach(function(a){(D.measures[a]||[]).forEach(function(m){if(m.headline)cols.push({area:a,m:m});});});
    if(!cols.length)return;
    var f=figure('Scoreboard','One headline metric per area (hover a header for its full name). Each cell is the system\'s place within its class, then the median. Click a header to sort.');
    var names=order(vis),sk='score:sort',sort=state[sk]||{col:-1,dir:1};
    var w=el('div',{'class':'scroll'});
    panels(names).forEach(function(p){
      w.appendChild(el('h4',{},p.title));
      var t=el('table',{'class':'vizgrid'}),hr=el('tr'),h0=el('th',{'class':'sys sort',title:'sort by name'},'System');
      h0.addEventListener('click',function(){state[sk]={col:-1,dir:sort.col===-1?-sort.dir:1};render();});hr.appendChild(h0);
      cols.forEach(function(c,i){var th=el('th',{'class':'sort',title:c.area+': '+c.m.label+(c.m.higher?' (higher is better)':' (lower is better)')},c.area+' · '+c.m.short+(sort.col===i?(sort.dir>0?' ▲':' ▼'):''));
        th.addEventListener('click',function(){state[sk]={col:i,dir:sort.col===i?-sort.dir:1};render();});hr.appendChild(th);});
      var th=el('thead');th.appendChild(hr);t.appendChild(th);var tb=el('tbody');
      var ns=p.names.slice();
      if(sort.col>=0){var m=cols[sort.col].m;ns.sort(function(a,b){var x=m.values[a],y=m.values[b];if(!x&&!y)return 0;if(!x)return 1;if(!y)return -1;return sort.dir*(x.place-y.place);});}
      else ns.sort(function(a,b){return sort.dir*SYS[a].label.localeCompare(SYS[b].label);});
      ns.forEach(function(n){var tr=el('tr'),c=el('td',{'class':'sys'});c.appendChild(name(n,true));tr.appendChild(c);
        cols.forEach(function(col){var v=col.m.values[n];
          if(!v){tr.appendChild(el('td',{'class':'plx'},col.m.omitted[n]||''));return;}
          var td=el('td',{'class':'pl pl'+heat(v),tabindex:'0','data-tip':SYS[n].label+'\n'+col.area+': '+col.m.label+'\n'+fmt(v.median)+(col.m.unit?' '+col.m.unit:'')+' (min '+fmt(v.min)+', max '+fmt(v.max)+')\nplace '+v.place+' of '+v.of+' in its class'},v.place+' / '+v.of);
          td.appendChild(el('small',{},fmt(v.median)));tr.appendChild(td);});
        tb.appendChild(tr);});
      t.appendChild(tb);w.appendChild(t);});
    f.appendChild(w);
    var rows=[];names.forEach(function(n){cols.forEach(function(c){var v=c.m.values[n];rows.push([SYS[n].label,c.area,c.m.label,v?v.place+' of '+v.of:(c.m.omitted[n]||''),v?v.median:'']);});});
    f.appendChild(twin(['System','Area','Metric','Place in class','Median'],rows));
    root.appendChild(f);}

  // ---- support matrix ------------------------------------------------------
  function matrix(root,vis){
    var M=D.matrix,f=figure('Support by area','Each cell names the area\'s dominant state (wrong and error first). Hover for the count of series in each state and the first errors; click to open the series list.');
    var names=order(vis).filter(function(n){return M.rows[n];});
    var rows=[];names.forEach(function(n){M.areas.forEach(function(a){var c=M.rows[n][a];if(c)c.series.forEach(function(s,i){var r=[SYS[n].label,a,s[0],(ICON[s[1]]||'')+s[1],s[2]||''];if(!i)r.id='series-'+n+'-'+a;rows.push(r);});});});
    var lazy=el('details',{'class':'twin'});lazy.appendChild(el('summary',{},'Show table (every series)'));
    function build(){if(lazy.dataset.built)return;lazy.dataset.built='1';var full=twin(['System','Area','Series','State','Reason or error'],rows);[].slice.call(full.childNodes,1).forEach(function(c){lazy.appendChild(c);});}
    lazy.addEventListener('toggle',function(){if(lazy.open)build();});
    var w=el('div',{'class':'scroll'});
    panels(names).forEach(function(p){
      w.appendChild(el('h4',{},p.title));
      var t=el('table',{'class':'vizgrid'}),hr=el('tr');hr.appendChild(el('th',{'class':'sys'},'System'));
      M.areas.forEach(function(a){hr.appendChild(el('th',{},a));});var th=el('thead');th.appendChild(hr);t.appendChild(th);
      var tb=el('tbody');p.names.forEach(function(n){var tr=el('tr');var c=el('td',{'class':'sys'});c.appendChild(name(n,true));tr.appendChild(c);
        M.areas.forEach(function(a){var cell=M.rows[n][a];
          if(!cell){tr.appendChild(el('td',{'class':'st st-out-of-scope'},'not run'));return;}
          var parts=Object.keys(cell.counts).map(function(k){return (ICON[k]||'')+k+': '+cell.counts[k];});
          var bad=cell.series.filter(function(s){return s[1]==='error'||s[1]==='wrong';}).slice(0,3).map(function(s){return (ICON[s[1]]||'')+s[0]+(s[2]?': '+String(s[2]).slice(0,120):'');});
          var td=el('td',{'class':'st st-'+cell.state.replace(/ /g,'-')});
          var a2=el('a',{href:'#series-'+n+'-'+a,'class':'st','data-tip':SYS[n].label+' · '+a+'\n'+parts.join('\n')+(bad.length?'\n\n'+bad.join('\n'):'')},(ICON[cell.state]||'')+cell.state);
          a2.addEventListener('click',function(e){e.preventDefault();lazy.open=true;build();var r=document.getElementById('series-'+n+'-'+a);if(r){r.scrollIntoView({block:'center'});r.style.outline='2px solid var(--accent)';}});
          td.appendChild(a2);tr.appendChild(td);});tb.appendChild(tr);});
      t.appendChild(tb);w.appendChild(t);});
    f.appendChild(w);f.appendChild(lazy);root.appendChild(f);}

  // ---- recall@10 vs QPS ----------------------------------------------------
  var PW=460;  // panel width of the chart being drawn
  var ROOTW=900;
  function panelWidth(n){var w=Math.max(260,ROOTW-26),cols=Math.max(1,Math.min(n||1,Math.floor((w+10)/470)));return Math.floor((w-10*(cols-1))/cols);}
  function curves(root,area,vis){
    var charts=D.curves[area]||[];if(!charts.length)return;
    var key='curve:'+area,fk=key+':full',sel=state[key]||charts[0].id,c=charts.filter(function(x){return x.id===sel;})[0]||charts[0];
    var f=figure('Recall@10 against QPS'+(area==='filtering'?' (filtered)':''),
      'One line per system: the best recall and QPS any of its configurations reached (Pareto frontier). QPS on a log scale. Wrong or failed series are left out.');
    if(charts.length>1){var s=el('select',{'aria-label':'scenario'});charts.forEach(function(x){var o=el('option',{value:x.id},x.title);if(x.id===c.id)o.selected=true;s.appendChild(o);});
      s.addEventListener('change',function(){state[key]=s.value;render();});f.appendChild(s);}
    toggle(f,fk,'full recall range');
    var lines=c.lines.filter(function(l){return vis[l.system];});
    var wrap=el('div',{'class':'panels'}),ps=panels(lines.map(function(l){return l.system;}));PW=panelWidth(ps.length);
    ps.forEach(function(p){
      var pl=lines.filter(function(l){return p.names.indexOf(l.system)>=0;}),box=el('div',{'class':'panel'});
      box.appendChild(el('h4',{},p.title));box.appendChild(legend(p.names));wrap.appendChild(box);
      lineChart(pl,box,!!state[fk]);});
    f.appendChild(wrap);
    var om=Object.keys(c.omitted).filter(function(n){return vis[n];});
    if(om.length)f.appendChild(el('p',{'class':'sub'},'Left out (wrong or error): '+om.map(function(n){return SYS[n].label+' ('+c.omitted[n].length+' series)';}).join(', ')));
    var rows=[];lines.forEach(function(l){l.points.forEach(function(pt){rows.push([SYS[l.system].label,pt.series,pt.recall,pt.qps,fmt(pt.qmin)+' – '+fmt(pt.qmax)]);});});
    f.appendChild(twin(['System','Series','recall@10','QPS (median)','QPS min – max'],rows));
    root.appendChild(f);}
  function lineChart(lines,box,full){
    var W=Math.max(260,PW),H=Math.round(Math.max(220,Math.min(W*0.62,360))),m={l:46,r:12,t:12,b:34};
    var all=[];lines.forEach(function(l){all=all.concat(l.points);});
    var svg=sv('svg',{'class':'chart',viewBox:'0 0 '+W+' '+H,role:'img','aria-label':'recall at 10 against queries per second'});box.appendChild(svg);
    if(!all.length){svg.appendChild(sv('text',{x:m.l,y:H/2},'no points'));return;}
    // The useful region by default: recall 0.8 to 1; lower points sit on the left edge, counted.
    var rmin=Math.min.apply(null,all.map(function(p){return p.recall;})),x0=full?Math.min(D.recall_floor,Math.floor(rmin*10)/10):0.8,x1=1;
    if(x1-x0<0.1)x0=x1-0.1;
    var shown=all.filter(function(p){return p.recall>=x0;}),qs=(shown.length?shown:all).map(function(p){return p.qps;});
    var y0=Math.floor(Math.log10(Math.min.apply(null,qs))),y1=Math.ceil(Math.log10(Math.max.apply(null,qs)));if(y1===y0)y1=y0+1;
    var X=function(v){return m.l+(v-x0)/(x1-x0)*(W-m.l-m.r);},Y=function(v){return H-m.b-(Math.log10(Math.min(Math.max(v,Math.pow(10,y0)),Math.pow(10,y1)))-y0)/(y1-y0)*(H-m.t-m.b);};
    var step=(x1-x0)>0.3?0.1:0.05;
    for(var v=x0;v<=x1+1e-9;v+=step){var xx=X(v);svg.appendChild(sv('line',{'class':'gridl',x1:xx,x2:xx,y1:m.t,y2:H-m.b}));svg.appendChild(sv('text',{x:xx,y:H-m.b+14,'text-anchor':'middle'},v.toFixed(2).replace(/0$/,'')));}
    for(var e=y0;e<=y1;e++){[1,2,5].forEach(function(k){var val=k*Math.pow(10,e);if(Math.log10(val)>y1+1e-9)return;if(k>1&&y1-y0>2)return;var yy=Y(val);
      svg.appendChild(sv('line',{'class':'gridl',x1:m.l,x2:W-m.r,y1:yy,y2:yy}));svg.appendChild(sv('text',{x:m.l-5,y:yy+3.5,'text-anchor':'end'},fmt(val)));});}
    svg.appendChild(sv('line',{'class':'axisl',x1:m.l,x2:W-m.r,y1:H-m.b,y2:H-m.b}));
    if(D.recall_floor>x0){var fx=X(D.recall_floor);svg.appendChild(sv('line',{'class':'axisl',x1:fx,x2:fx,y1:m.t,y2:H-m.b}));svg.appendChild(sv('text',{x:fx+3,y:m.t+8},'recall '+D.recall_floor));}
    svg.appendChild(sv('text',{x:(m.l+W-m.r)/2,y:H-4,'text-anchor':'middle'},'recall@10'));
    svg.appendChild(sv('text',{x:10,y:(m.t+H-m.b)/2,'text-anchor':'middle',transform:'rotate(-90 10 '+(m.t+H-m.b)/2+')'},'QPS (log)'));
    var below=0;
    lines.forEach(function(l){
      var vp=l.points.filter(function(p){return p.recall>=x0;}),hid=l.points.filter(function(p){return p.recall<x0;});
      if(vp.length>1){var d=vp.map(function(p,i){return (i?'L':'M')+X(p.recall).toFixed(1)+' '+Y(p.qps).toFixed(1);}).join('');
        svg.appendChild(sv('path',{d:d,style:'fill:none;stroke:'+color(l.system)+';stroke-width:2;stroke-linejoin:round'}));}
      vp.forEach(function(p){svg.appendChild(marker(l.system,X(p.recall),Y(p.qps),4));});
      if(hid.length){below+=hid.length;var best=hid.reduce(function(a,b){return b.qps>a.qps?b:a;});
        var ex=m.l+2,ey=Y(best.qps);svg.appendChild(sv('path',{d:'M'+(ex+5)+' '+(ey-4)+'L'+(ex-1)+' '+ey+'L'+(ex+5)+' '+(ey+4),style:'fill:none;stroke:'+color(l.system)+';stroke-width:2'}));
        svg.appendChild(hit(sv('rect',{x:m.l-2,y:ey-10,width:16,height:20}),SYS[l.system].label+'\n'+hid.length+' point(s) below recall '+x0+'\nbest of them: recall '+fmt(best.recall)+', QPS '+fmt(best.qps)));}});
    if(below)svg.appendChild(sv('text',{x:m.l+4,y:H-m.b-5},'‹ '+below+' point'+(below>1?'s':'')+' below recall '+x0));
    lines.forEach(function(l){l.points.forEach(function(p){if(p.recall<x0)return;
      svg.appendChild(hit(sv('circle',{cx:X(p.recall),cy:Y(p.qps),r:12}),SYS[l.system].label+'\n'+p.series+'\nrecall@10 '+fmt(p.recall)+' ('+fmt(p.rmin)+' – '+fmt(p.rmax)+')\nQPS '+fmt(p.qps)+' ('+fmt(p.qmin)+' – '+fmt(p.qmax)+')'));});});}

  // ---- headline bars -------------------------------------------------------
  function bars(root,area,vis){
    var ms=D.measures[area]||[];if(!ms.length)return;
    var key='bar:'+area,def=ms.filter(function(x){return x.headline;})[0]||ms[0],sel=state[key]||def.id,M=ms.filter(function(x){return x.id===sel;})[0]||def,logk=key+':log';
    var f=figure('Headline metric','Median of the repetitions; the whisker spans min to max. '+(M.higher?'Higher is better.':'Lower is better.')+(M.note?' '+M.note.charAt(0).toUpperCase()+M.note.slice(1)+'.':''));
    var s=el('select',{'aria-label':'metric'});ms.forEach(function(x){var o=el('option',{value:x.id},x.label);if(x.id===M.id)o.selected=true;s.appendChild(o);});
    s.addEventListener('change',function(){state[key]=s.value;render();});f.appendChild(s);
    toggle(f,logk,'log scale');
    var names=order(vis).filter(function(n){return M.values[n]||M.omitted[n];});
    var wrap=el('div',{'class':'panels'}),ps=panels(names);PW=panelWidth(ps.length);
    ps.forEach(function(p){var box=el('div',{'class':'panel'});box.appendChild(el('h4',{},p.title));wrap.appendChild(box);box.appendChild(barChart(M,p.names,!!state[logk]));});
    f.appendChild(wrap);
    var rows=names.map(function(n){var v=M.values[n];return v?[SYS[n].label,v.median,v.min,v.max,v.place+' of '+v.of,v.series||M.series]:[SYS[n].label,M.omitted[n],'','','','']; });
    f.appendChild(twin(['System',M.metric+(M.unit?' ('+M.unit+')':''),'min','max','place in class','series'],rows));
    root.appendChild(f);}
  function barChart(M,names,log){
    var W=Math.max(260,PW),lw=Math.min(160,Math.round(W*0.36)),rh=22,m={t:6,r:58,b:22};
    var have=names.filter(function(n){return M.values[n];}).sort(function(a,b){var x=M.values[a].median,y=M.values[b].median;return M.higher?y-x:x-y;});
    var rest=names.filter(function(n){return !M.values[n];});
    var rowsN=have.concat(rest),H=m.t+rowsN.length*rh+m.b;
    var svg=sv('svg',{'class':'chart',viewBox:'0 0 '+W+' '+H,role:'img','aria-label':M.label});
    var vmax=Math.max.apply(null,have.map(function(n){return M.values[n].max;}).concat([0]));
    var vmin=Math.min.apply(null,have.map(function(n){return Math.max(M.values[n].min,1e-9);}).concat([vmax||1]));
    log=log&&vmax>0;var l0=log?Math.floor(Math.log10(vmin)):0,l1=log?Math.ceil(Math.log10(vmax)):0;if(log&&l1===l0)l1=l0+1;
    var x0=lw,x1=W-m.r;
    var X=function(v){if(log)return x0+(Math.log10(Math.max(v,Math.pow(10,l0)))-l0)/(l1-l0)*(x1-x0);return x0+(vmax?v/vmax:0)*(x1-x0);};
    var ticks=[];if(log){for(var e=l0;e<=l1;e++)ticks.push(Math.pow(10,e));}else if(vmax){var st=Math.pow(10,Math.floor(Math.log10(vmax)));if(vmax/st<3)st/=2;for(var t=0;t<=vmax*1.0001;t+=st)ticks.push(t);}
    ticks.forEach(function(t){var xx=X(t);svg.appendChild(sv('line',{'class':'gridl',x1:xx,x2:xx,y1:m.t,y2:H-m.b}));svg.appendChild(sv('text',{x:xx,y:H-m.b+14,'text-anchor':'middle'},fmt(t)));});
    svg.appendChild(sv('line',{'class':'axisl',x1:x0,x2:x0,y1:m.t,y2:H-m.b}));
    rowsN.forEach(function(n,i){
      var y=m.t+i*rh,cy=y+rh/2,lab=SYS[n].label,max=Math.max(8,Math.floor((lw-24)/6.2));
      svg.appendChild(marker(n,9,cy,4));
      svg.appendChild(sv('text',{'class':'lbl',x:lw-6,y:cy+4,'text-anchor':'end'},lab.length>max?lab.slice(0,max-1)+'…':lab));
      var v=M.values[n];
      if(!v){var st=String(M.omitted[n]);svg.appendChild(sv('text',{x:x0+6,y:cy+4},(ICON[st]||'')+st+' (no bar)'));return;}
      var xe=X(v.median),bw=Math.max(1,xe-x0),hollow=SYS[n].deployment==='embedded';
      svg.appendChild(sv('rect',{x:x0,y:cy-6,width:bw,height:12,rx:2,style:hollow?'fill:var(--surface);stroke:'+color(n)+';stroke-width:2':'fill:'+color(n)}));
      var a=X(v.min),b=X(v.max);
      svg.appendChild(sv('path',{d:'M'+a+' '+cy+'H'+b+'M'+a+' '+(cy-4)+'V'+(cy+4)+'M'+b+' '+(cy-4)+'V'+(cy+4),style:'stroke:var(--ink);stroke-width:1.2;fill:none'}));
      svg.appendChild(sv('text',{'class':'val',x:Math.max(xe,b)+4,y:cy+4},fmt(v.median)));
      svg.appendChild(hit(sv('rect',{x:0,y:y,width:W,height:rh}),lab+'\n'+M.label+'\nmedian '+fmt(v.median)+(M.unit?' '+M.unit:'')+'\nmin '+fmt(v.min)+', max '+fmt(v.max)+'\nplace '+v.place+' of '+v.of+' in its class'+(v.series?'\n'+v.series:'')));});
    return svg;}

  // ---- place grid ------------------------------------------------------------
  function places(root,area,vis){
    var ms=(D.measures[area]||[]).filter(function(m){return m.grid;});if(!ms.length)return;
    var f=figure('Places','Each column ranks the systems of one class on one metric (1 = best; ties share a place); hover a header for its full name. Wrong, failed and unsupported series get no place. Darker is better.');
    var names=order(vis).filter(function(n){return ms.some(function(m){return m.values[n]||m.omitted[n];});});
    var w=el('div',{'class':'scroll'});
    panels(names).forEach(function(p){
      w.appendChild(el('h4',{},p.title));
      var t=el('table',{'class':'vizgrid'}),hr=el('tr');hr.appendChild(el('th',{'class':'sys'},'System'));
      ms.forEach(function(m){hr.appendChild(el('th',{title:m.label+(m.higher?' (higher is better)':' (lower is better)')},m.short));});
      var th=el('thead');th.appendChild(hr);t.appendChild(th);var tb=el('tbody');
      p.names.forEach(function(n){var tr=el('tr'),c=el('td',{'class':'sys'});c.appendChild(name(n,true));tr.appendChild(c);
        ms.forEach(function(m){var v=m.values[n];
          if(!v){var st=m.omitted[n]||'';tr.appendChild(el('td',{'class':'plx'},(ICON[st]||'')+st));return;}
          tr.appendChild(el('td',{'class':'pl pl'+heat(v),tabindex:'0','data-tip':SYS[n].label+'\n'+m.label+'\n'+fmt(v.median)+(m.unit?' '+m.unit:'')+' (min '+fmt(v.min)+', max '+fmt(v.max)+')\nplace '+v.place+' of '+v.of},v.place+' / '+v.of));});
        tb.appendChild(tr);});
      t.appendChild(tb);w.appendChild(t);});
    f.appendChild(w);
    var rows=[];names.forEach(function(n){ms.forEach(function(m){var v=m.values[n];if(v)rows.push([SYS[n].label,m.label,v.place+' of '+v.of,v.median]);else if(m.omitted[n])rows.push([SYS[n].label,m.label,m.omitted[n],'']);});});
    f.appendChild(twin(['System','Metric','Place in class','Median'],rows));
    root.appendChild(f);}

  // ---- render ----------------------------------------------------------------
  function render(){
    var vis=visible(),top=document.getElementById('viz-overview');
    ROOTW=top.clientWidth||900;top.textContent='';scoreboard(top,vis);matrix(top,vis);
    [].slice.call(document.querySelectorAll('.viz[data-area]')).forEach(function(root){
      var a=root.getAttribute('data-area');root.textContent='';ROOTW=root.clientWidth||900;
      if(a==='vector'||a==='filtering')curves(root,a,vis);
      bars(root,a,vis);places(root,a,vis);});}
  function show(e){var t=e.target.closest&&e.target.closest('[data-tip]');if(!t){tip.style.display='none';return;}
    tip.textContent=t.getAttribute('data-tip');tip.style.display='block';
    var r=t.getBoundingClientRect(),x=(e.type!=='focusin')?e.clientX:r.left+r.width/2,y=(e.type!=='focusin')?e.clientY:r.top;
    var w=tip.offsetWidth,h=tip.offsetHeight;tip.style.left=Math.max(4,Math.min(x+12,innerWidth-w-4))+'px';tip.style.top=Math.max(4,y-h-10<4?y+16:y-h-10)+'px';}
  document.addEventListener('mousemove',show);document.addEventListener('focusin',show);
  document.addEventListener('mouseleave',function(){tip.style.display='none';});
  [].slice.call(document.querySelectorAll('.controls input,.controls select')).forEach(function(e){e.addEventListener('input',render);e.addEventListener('change',render);});
  var rt;addEventListener('resize',function(){clearTimeout(rt);rt=setTimeout(render,150);});
  render();
})();
"""
