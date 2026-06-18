p = '/root/BigData_FussballScouting/web/scouting_dashboard.html'
s = open(p, encoding='utf-8').read()
edits = [
 ('width:340px; max-width:92vw; height:440px; display:none;',
  'width:560px; max-width:95vw; height:72vh; min-height:540px; display:none;'),
 ('.msg { padding:8px 11px; border-radius:10px; font-size:13px; max-width:90%; line-height:1.45; }',
  '.msg { padding:9px 12px; border-radius:10px; font-size:13.5px; max-width:96%; line-height:1.5; }'),
 ('.msg.bot pre { white-space:pre-wrap; word-break:break-word; font-family:inherit; margin:0; }',
  '.msg.bot pre { white-space:pre; overflow-x:auto; font-family:"Consolas","SF Mono","Menlo","DejaVu Sans Mono",monospace; font-size:12.5px; line-height:1.6; margin:0; }'),
]
for old, new in edits:
    print('Treffer:', s.count(old), '->', old[:35])
    s = s.replace(old, new)
open(p, 'w', encoding='utf-8').write(s)
print('FERTIG')
