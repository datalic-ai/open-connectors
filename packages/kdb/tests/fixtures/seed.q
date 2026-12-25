/ Outdoor-retail seed for a manually started q process (kdb+ personal edition or licensed).
/   q -p 55000 -b      then   \l tests/fixtures/seed.q
/ -b blocks client writes, so load this from the q console, not over IPC.
wh:`$("dub-1";"dub-1";"dub-1";"cork-2";"cork-2";"gal-3")
zn:`cold`ambient`dock`cold`ambient`ambient
base:3.5 17.2 11.8 4.1 18.9 16.4
hum:81 48.5 63 79.5 45 52.5
t0:.z.p-0D01:00
sensors:raze {[i] ([] ts:t0+0D00:01*til 60; warehouse:60#wh i; zone:60#zn i;
  temperature:base[i]+0.4*sin (til 60)%10; humidity:hum[i]-1.5*sin (til 60)%10)} each til 6
routes:`$("/api/cart";"/api/checkout";"/api/inventory";"/api/session")
typ:120 480 70 30f
api_latency:raze {[i] ([] ts:t0+0D00:00:15*til 240; route:240#routes i;
  latency_ms:typ[i]*0.6+((37*til 240) mod 100)%100; status:?[7=(til 240) mod 50;500;200])} each til 4
