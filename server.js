// ============================================================
//  TerraCapital — Serveur Node.js
//  - Marché global partagé entre tous les joueurs
//  - Timers cultures côté serveur (tournent 24/7)
//  - Auth + sauvegarde Supabase
//  - WebSocket temps réel via Socket.io
//  - Système d'amis MUTUELS avec demandes d'amis
//  - Profils publics avec stats réelles
// ============================================================

const express    = require('express');
const http       = require('http');
const { Server } = require('socket.io');
const fetch      = require('node-fetch');
const path       = require('path');

const app    = express();
const server = http.createServer(app);
const io     = new Server(server, {
  cors: { origin: '*', methods: ['GET','POST'] }
});

app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));

// ===== SUPABASE =====
const SB_URL = process.env.SUPABASE_URL || 'https://xhhdzconcmmcxwcqzejx.supabase.co';
const SB_KEY = process.env.SUPABASE_KEY || 'sb_publishable_YRO5_plGZlX93pd0QByTMg_gi6iOucx';

function sbFetch(path, method, body) {
  const headers = {
    'apikey': SB_KEY,
    'Authorization': 'Bearer ' + SB_KEY,
    'Content-Type': 'application/json',
    'Prefer': ''
  };
  const m = method || 'GET';
  if (m === 'POST' || m === 'PATCH') headers['Prefer'] = 'return=representation';
  if (m === 'POST' && path.startsWith('friendships')) headers['Prefer'] = 'resolution=ignore-duplicates,return=representation';
  if (m === 'DELETE') headers['Prefer'] = '';

  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(), 10000);

  return fetch(SB_URL + '/rest/v1/' + path, {
    method: m,
    headers,
    body: body ? JSON.stringify(body) : undefined,
    signal: controller.signal
  })
  .then(async r => {
    clearTimeout(timeout);
    const text = await r.text().catch(() => '');
    if (!text) return null;
    try { return JSON.parse(text); } catch(e) { return null; }
  })
  .catch(err => {
    clearTimeout(timeout);
    console.error('sbFetch error [' + m + ' ' + path + ']:', err.message || err);
    return null;
  });
}

// ===== CONSTANTES JEUX =====
const COM         = 0.03;
const IMPORT_RATE = 0.25;

const SEEDS = [
  // ── EUROPE ──
  {id:'wheat',       nm:'Blé',                  ico:'🌾', pr:0.05,  gMs:180000,    hMs:72000,    bv:0.0560, reg:'Europe'},
  {id:'carrot',      nm:'Carotte',              ico:'🥕', pr:0.08,  gMs:300000,    hMs:120000,   bv:0.0897, reg:'Europe'},
  {id:'tomato',      nm:'Tomate',               ico:'🍅', pr:0.18,  gMs:900000,    hMs:360000,   bv:0.2023, reg:'Europe'},
  {id:'grape',       nm:'Raisin',               ico:'🍇', pr:0.45,  gMs:3600000,   hMs:1200000,  bv:0.5115, reg:'Europe'},
  {id:'olive',       nm:'Olive',                ico:'🫒', pr:3.50,  gMs:86400000,  hMs:28800000, bv:5.3200, reg:'Europe'},
  {id:'potato',      nm:'Pomme de terre',       ico:'🥔', pr:0.07,  gMs:240000,    hMs:96000,    bv:0.0785, reg:'Europe'},
  {id:'lemon',       nm:'Citron',               ico:'🍋', pr:0.35,  gMs:2700000,   hMs:900000,   bv:0.3964, reg:'Europe'},
  {id:'peach',       nm:'Pêche',                ico:'🍑', pr:0.70,  gMs:9000000,   hMs:3000000,  bv:0.8132, reg:'Europe'},
  {id:'garlic',      nm:'Ail',                  ico:'🧄', pr:0.15,  gMs:720000,    hMs:300000,   bv:0.1685, reg:'Europe'},
  {id:'onion',       nm:'Oignon',               ico:'🧅', pr:0.10,  gMs:480000,    hMs:180000,   bv:0.1122, reg:'Europe'},
  {id:'strawberry',  nm:'Fraise',               ico:'🍓', pr:0.28,  gMs:1600000,   hMs:540000,   bv:0.3157, reg:'Europe'},
  {id:'cherry',      nm:'Cerise',               ico:'🍒', pr:0.55,  gMs:5400000,   hMs:1800000,  bv:0.6298, reg:'Europe'},
  {id:'apple',       nm:'Pomme',                ico:'🍎', pr:0.40,  gMs:3200000,   hMs:1080000,  bv:0.4539, reg:'Europe'},
  {id:'pear',        nm:'Poire',                ico:'🍐', pr:0.42,  gMs:3600000,   hMs:1200000,  bv:0.4774, reg:'Europe'},
  {id:'sunflower',   nm:'Tournesol',            ico:'🌻', pr:0.22,  gMs:1200000,   hMs:480000,   bv:0.2476, reg:'Europe'},
  {id:'lavender',    nm:'Lavande',              ico:'💜', pr:1.80,  gMs:32400000,  hMs:10800000, bv:2.2860, reg:'Europe'},
  {id:'truffle',     nm:'Truffe',               ico:'🍄', pr:8.00,  gMs:259200000, hMs:86400000, bv:18.5600,reg:'Europe'},
  {id:'saffron',     nm:'Safran',               ico:'🌸', pr:12.00, gMs:432000000, hMs:144000000,bv:37.4400,reg:'Europe'},
  {id:'raspberry',   nm:'Framboise',            ico:'🫐', pr:0.65,  gMs:7200000,   hMs:2400000,  bv:0.7497, reg:'Europe'},
  {id:'blueberry',   nm:'Myrtille',             ico:'🫐', pr:0.80,  gMs:10800000,  hMs:3600000,  bv:0.9360, reg:'Europe'},
  {id:'mushroom',    nm:'Champignon',           ico:'🍄', pr:0.50,  gMs:4500000,   hMs:1500000,  bv:0.5704, reg:'Europe'},
  {id:'mint',        nm:'Menthe',               ico:'🌿', pr:0.12,  gMs:600000,    hMs:240000,   bv:0.1347, reg:'Europe'},
  {id:'thyme',       nm:'Thym',                 ico:'🌱', pr:0.20,  gMs:1080000,   hMs:360000,   bv:0.2250, reg:'Europe'},
  {id:'rosemary',    nm:'Romarin',              ico:'🌿', pr:0.25,  gMs:1440000,   hMs:480000,   bv:0.2817, reg:'Europe'},
  {id:'fig',         nm:'Figue',                ico:'🫒', pr:1.10,  gMs:18000000,  hMs:6000000,  bv:1.3237, reg:'Europe'},
  {id:'hemp',        nm:'Chanvre',              ico:'🌿', pr:0.90,  gMs:12600000,  hMs:4200000,  bv:1.0605, reg:'Europe'},
  {id:'barley',      nm:'Orge',                 ico:'🌾', pr:0.06,  gMs:210000,    hMs:84000,    bv:0.0673, reg:'Europe'},
  {id:'rye',         nm:'Seigle',               ico:'🌾', pr:0.07,  gMs:240000,    hMs:96000,    bv:0.0785, reg:'Europe'},
  // ── ASIE ──
  {id:'rice',        nm:'Riz',                  ico:'🍚', pr:0.12,  gMs:1800000,   hMs:600000,   bv:0.1354, reg:'Asie'},
  {id:'pepper',      nm:'Piment',               ico:'🌶️', pr:0.60,  gMs:7200000,   hMs:2400000,  bv:0.6920, reg:'Asie'},
  {id:'mango',       nm:'Mangue',               ico:'🥭', pr:0.55,  gMs:4800000,   hMs:1600000,  bv:0.6282, reg:'Asie'},
  {id:'eggplant',    nm:'Aubergine',            ico:'🍆', pr:0.25,  gMs:1500000,   hMs:600000,   bv:0.2817, reg:'Asie'},
  {id:'coconut',     nm:'Noix de coco',         ico:'🥥', pr:0.90,  gMs:14400000,  hMs:4800000,  bv:1.0680, reg:'Asie'},
  {id:'lychee',      nm:'Litchi',               ico:'🍒', pr:1.40,  gMs:21600000,  hMs:7200000,  bv:1.7080, reg:'Asie'},
  {id:'durian',      nm:'Durian',               ico:'🌵', pr:2.20,  gMs:43200000,  hMs:14400000, bv:2.9040, reg:'Asie'},
  {id:'ginger',      nm:'Gingembre',            ico:'🫚', pr:0.45,  gMs:3600000,   hMs:1200000,  bv:0.5115, reg:'Asie'},
  {id:'turmeric',    nm:'Curcuma',              ico:'🟡', pr:0.80,  gMs:10800000,  hMs:3600000,  bv:0.9360, reg:'Asie'},
  {id:'bamboo',      nm:'Bambou',               ico:'🎋', pr:0.30,  gMs:2700000,   hMs:900000,   bv:0.3397, reg:'Asie'},
  {id:'tea',         nm:'Thé',                  ico:'🍵', pr:1.50,  gMs:25200000,  hMs:8400000,  bv:1.8550, reg:'Asie'},
  {id:'jasmine',     nm:'Jasmin',               ico:'🌸', pr:2.80,  gMs:57600000,  hMs:19200000, bv:3.8827, reg:'Asie'},
  {id:'longan',      nm:'Longan',               ico:'🍇', pr:1.20,  gMs:18000000,  hMs:6000000,  bv:1.4440, reg:'Asie'},
  {id:'rambutan',    nm:'Ramboutan',            ico:'🔴', pr:1.80,  gMs:32400000,  hMs:10800000, bv:2.2860, reg:'Asie'},
  {id:'starfruit',   nm:'Carambole',            ico:'⭐', pr:1.10,  gMs:16200000,  hMs:5400000,  bv:1.3145, reg:'Asie'},
  {id:'papaya',      nm:'Papaye',               ico:'🧡', pr:0.35,  gMs:2700000,   hMs:900000,   bv:0.3964, reg:'Asie'},
  {id:'dragon',      nm:'Pitaya',               ico:'🐉', pr:2.50,  gMs:50400000,  hMs:16800000, bv:3.3833, reg:'Asie'},
  {id:'wasabi',      nm:'Wasabi',               ico:'🥬', pr:5.00,  gMs:151200000, hMs:50400000, bv:9.1000, reg:'Asie'},
  {id:'cardamom',    nm:'Cardamome',            ico:'🫛', pr:4.00,  gMs:108000000, hMs:36000000, bv:6.4800, reg:'Asie'},
  {id:'clove',       nm:'Clou de girofle',      ico:'🌰', pr:3.00,  gMs:72000000,  hMs:24000000, bv:4.3600, reg:'Asie'},
  {id:'sesame',      nm:'Sésame',               ico:'🌾', pr:0.18,  gMs:1080000,   hMs:360000,   bv:0.2025, reg:'Asie'},
  {id:'lotus',       nm:'Lotus',                ico:'🪷', pr:1.60,  gMs:28800000,  hMs:9600000,  bv:2.0053, reg:'Asie'},
  {id:'tofu',        nm:'Soja',                 ico:'🫘', pr:0.14,  gMs:720000,    hMs:288000,   bv:0.1573, reg:'Asie'},
  {id:'persimmon',   nm:'Kaki',                 ico:'🍊', pr:0.70,  gMs:9000000,   hMs:3000000,  bv:0.8132, reg:'Asie'},
  // ── AMÉRIQUES ──
  {id:'corn',        nm:'Maïs',                 ico:'🌽', pr:0.30,  gMs:5400000,   hMs:1800000,  bv:0.3435, reg:'Amériques'},
  {id:'avocado',     nm:'Avocat',               ico:'🥑', pr:1.20,  gMs:21600000,  hMs:7200000,  bv:1.4640, reg:'Amériques'},
  {id:'coffee',      nm:'Café',                 ico:'☕', pr:2.00,  gMs:43200000,  hMs:14400000, bv:2.6400, reg:'Amériques'},
  {id:'banana',      nm:'Banane',               ico:'🍌', pr:0.22,  gMs:1200000,   hMs:480000,   bv:0.2476, reg:'Amériques'},
  {id:'pumpkin',     nm:'Citrouille',           ico:'🎃', pr:0.40,  gMs:3200000,   hMs:1100000,  bv:0.4539, reg:'Amériques'},
  {id:'cacao',       nm:'Cacao',                ico:'🍫', pr:2.50,  gMs:64800000,  hMs:21600000, bv:3.5500, reg:'Amériques'},
  {id:'pineapple',   nm:'Ananas',               ico:'🍍', pr:0.45,  gMs:3960000,   hMs:1320000,  bv:0.5122, reg:'Amériques'},
  {id:'manioc',      nm:'Manioc',               ico:'🪵', pr:0.16,  gMs:900000,    hMs:360000,   bv:0.1799, reg:'Amériques'},
  {id:'sweet_potato',nm:'Patate douce',         ico:'🍠', pr:0.13,  gMs:660000,    hMs:264000,   bv:0.1460, reg:'Amériques'},
  {id:'quinoa',      nm:'Quinoa',               ico:'🌾', pr:0.85,  gMs:12600000,  hMs:4200000,  bv:1.0016, reg:'Amériques'},
  {id:'acai',        nm:'Açaï',                 ico:'🫐', pr:3.20,  gMs:79200000,  hMs:26400000, bv:4.7573, reg:'Amériques'},
  {id:'mate',        nm:'Maté',                 ico:'🧉', pr:1.10,  gMs:18000000,  hMs:6000000,  bv:1.3237, reg:'Amériques'},
  {id:'vanilla',     nm:'Vanille',              ico:'🌼', pr:6.00,  gMs:172800000, hMs:57600000, bv:11.5200,reg:'Amériques'},
  {id:'passion',     nm:'Fruit de la passion',  ico:'💛', pr:1.30,  gMs:20700000,  hMs:6900000,  bv:1.5806, reg:'Amériques'},
  {id:'paprika',     nm:'Paprika',              ico:'🌶️', pr:0.75,  gMs:10080000,  hMs:3360000,  bv:0.8750, reg:'Amériques'},
  {id:'pecan',       nm:'Pécan',                ico:'🌰', pr:1.90,  gMs:36000000,  hMs:12000000, bv:2.4447, reg:'Amériques'},
  {id:'blueberry2',  nm:'Bleuet',               ico:'🫐', pr:0.95,  gMs:14400000,  hMs:4800000,  bv:1.1273, reg:'Amériques'},
  {id:'maple',       nm:"Sirop d'érable",       ico:'🍁', pr:4.50,  gMs:129600000, hMs:43200000, bv:7.7400, reg:'Amériques'},
  {id:'cranberry',   nm:'Canneberge',           ico:'🍒', pr:1.00,  gMs:16200000,  hMs:5400000,  bv:1.1950, reg:'Amériques'},
  {id:'tobacco',     nm:'Tabac',                ico:'🍂', pr:1.70,  gMs:30600000,  hMs:10200000, bv:2.1448, reg:'Amériques'},
  {id:'rubber',      nm:'Hévéa',                ico:'🌳', pr:2.30,  gMs:50400000,  hMs:16800000, bv:3.1127, reg:'Amériques'},
  {id:'guarana',     nm:'Guarana',              ico:'🔴', pr:2.80,  gMs:64800000,  hMs:21600000, bv:3.9760, reg:'Amériques'},
  // ── AFRIQUE ──
  {id:'baobab',      nm:'Baobab',               ico:'🌳', pr:4.00,  gMs:108000000, hMs:36000000, bv:6.4800, reg:'Afrique'},
  {id:'kola',        nm:'Cola',                 ico:'🌰', pr:1.50,  gMs:25200000,  hMs:8400000,  bv:1.8550, reg:'Afrique'},
  {id:'shea',        nm:'Karité',               ico:'🫧', pr:2.00,  gMs:43200000,  hMs:14400000, bv:2.6400, reg:'Afrique'},
  {id:'moringa',     nm:'Moringa',              ico:'🌿', pr:2.50,  gMs:57600000,  hMs:19200000, bv:3.4667, reg:'Afrique'},
  {id:'rooibos',     nm:'Rooibos',              ico:'🍵', pr:1.80,  gMs:32400000,  hMs:10800000, bv:2.2860, reg:'Afrique'},
  {id:'argan',       nm:'Argan',                ico:'🌰', pr:5.50,  gMs:162000000, hMs:54000000, bv:10.2850,reg:'Afrique'},
  {id:'millet',      nm:'Mil',                  ico:'🌾', pr:0.08,  gMs:360000,    hMs:144000,   bv:0.0897, reg:'Afrique'},
  {id:'sorghum',     nm:'Sorgho',               ico:'🌾', pr:0.09,  gMs:420000,    hMs:168000,   bv:0.1010, reg:'Afrique'},
  {id:'yam',         nm:'Igname',               ico:'🍠', pr:0.30,  gMs:2520000,   hMs:840000,   bv:0.3395, reg:'Afrique'},
  {id:'okra',        nm:'Gombo',                ico:'🫑', pr:0.20,  gMs:1260000,   hMs:420000,   bv:0.2252, reg:'Afrique'},
  {id:'hibiscus',    nm:'Hibiscus',             ico:'🌺', pr:1.20,  gMs:18000000,  hMs:6000000,  bv:1.4440, reg:'Afrique'},
  {id:'enset',       nm:'Faux bananier',        ico:'🍌', pr:0.50,  gMs:4500000,   hMs:1500000,  bv:0.5704, reg:'Afrique'},
  {id:'njansang',    nm:'Njansang',             ico:'🌰', pr:3.00,  gMs:72000000,  hMs:24000000, bv:4.3600, reg:'Afrique'},
  {id:'teff',        nm:'Teff',                 ico:'🌾', pr:0.60,  gMs:6300000,   hMs:2100000,  bv:0.6895, reg:'Afrique'},
  {id:'fonio',       nm:'Fonio',                ico:'🌾', pr:0.70,  gMs:7560000,   hMs:2520000,  bv:0.8085, reg:'Afrique'},
  {id:'sheanut',     nm:'Noix de palme',        ico:'🌴', pr:0.80,  gMs:10800000,  hMs:3600000,  bv:0.9360, reg:'Afrique'},
  // ── OCÉANIE ──
  {id:'macadamia',   nm:'Macadamia',            ico:'🌰', pr:3.50,  gMs:86400000,  hMs:28800000, bv:5.3200, reg:'Océanie'},
  {id:'tamarillo',   nm:'Tamarillo',            ico:'🍅', pr:1.40,  gMs:21600000,  hMs:7200000,  bv:1.7080, reg:'Océanie'},
  {id:'feijoa',      nm:'Feijoa',               ico:'🍈', pr:1.10,  gMs:16200000,  hMs:5400000,  bv:1.3145, reg:'Océanie'},
  {id:'quandong',    nm:'Quandong',             ico:'🍑', pr:2.00,  gMs:43200000,  hMs:14400000, bv:2.6400, reg:'Océanie'},
  {id:'kangaroo_apple',nm:'Pomme kangourou',    ico:'🍏', pr:1.80,  gMs:32400000,  hMs:10800000, bv:2.2860, reg:'Océanie'},
  {id:'wattleseed',  nm:"Graine d'acacia",      ico:'🌰', pr:2.20,  gMs:46800000,  hMs:15600000, bv:2.9407, reg:'Océanie'},
  {id:'lemon_myrtle',nm:'Myrte citronnée',      ico:'🍋', pr:3.20,  gMs:79200000,  hMs:26400000, bv:4.7573, reg:'Océanie'},
  {id:'bunya',       nm:'Bunya',                ico:'🌲', pr:2.80,  gMs:64800000,  hMs:21600000, bv:3.9760, reg:'Océanie'},
  {id:'davidson',    nm:"Prune de Davidson",    ico:'🔵', pr:4.00,  gMs:108000000, hMs:36000000, bv:6.4800, reg:'Océanie'},
  {id:'munthari',    nm:'Munthari',             ico:'🫐', pr:3.50,  gMs:86400000,  hMs:28800000, bv:5.3200, reg:'Océanie'},
];

const PLOT_PRICES = [0, 1.00, 2.50, 5.00, 9.00, 14.00, 20.00, 28.00, 38.00, 50.00];

const EVENTS = [
  // Normaux Europe
  {txt:'🌵 Sécheresse Europe — céréales +40%',              crops:['wheat','grape','carrot','olive','barley','rye'],  m:1.40, crash:false},
  {txt:'🚢 Crise logistique mondiale — tout +20%',          crops:null,                                               m:1.20, crash:false},
  {txt:'📉 Surplus mondial blé — blé et orge −30%',         crops:['wheat','barley','rye'],                          m:0.70, crash:false},
  {txt:'🧊 Gel tardif — tomates, cerises et fraises −25%',  crops:['tomato','cherry','strawberry','peach'],           m:0.75, crash:false},
  {txt:'🌹 Boom herbes aromatiques — lavande +60%',         crops:['lavender','mint','thyme','rosemary'],             m:1.60, crash:false},
  {txt:'🍄 Folie truffes — truffes et champignons +80%',    crops:['truffle','mushroom'],                             m:1.80, crash:false},
  {txt:'🫒 Tendance méditerranéenne — olives et figues +45%',crops:['olive','fig','grape','lemon'],                   m:1.45, crash:false},
  // Normaux Asie
  {txt:'☕ Boom café en Asie — café +65%',                  crops:['coffee','tea'],                                   m:1.65, crash:false},
  {txt:'🔥 Canicule — piments et paprika très demandés +50%',crops:['pepper','paprika','ginger'],                     m:1.50, crash:false},
  {txt:'🍵 Mode bien-être — thé, curcuma et jasmin +55%',   crops:['tea','turmeric','jasmine','lotus'],               m:1.55, crash:false},
  {txt:'🐉 Pitaya viral en Occident — pitaya +70%',         crops:['dragon','lychee','rambutan'],                     m:1.70, crash:false},
  {txt:'🌶️ Cuisine épicée tendance — cardamome et clou +50%',crops:['cardamom','clove','wasabi','pepper'],            m:1.50, crash:false},
  // Normaux Amériques
  {txt:'🥑 Tendance santé — avocat et quinoa +35%',         crops:['avocado','quinoa','acai'],                        m:1.35, crash:false},
  {txt:'🍫 Prix cacao mondial — cacao et vanille +55%',     crops:['cacao','vanilla'],                                m:1.55, crash:false},
  {txt:'🌽 Éthanol : demande maïs +40%',                    crops:['corn','sugarcane','manioc'],                      m:1.40, crash:false},
  {txt:'🍁 Ruée sirop — érable et canneberge +60%',         crops:['maple','cranberry','blueberry2'],                 m:1.60, crash:false},
  {txt:'☕ Révolution guarana — guarana et maté +65%',       crops:['guarana','mate','acai'],                          m:1.65, crash:false},
  {txt:'🍌 Pénurie bananes mondiales — banane +45%',         crops:['banana','pineapple','passion'],                   m:1.45, crash:false},
  // Normaux Afrique
  {txt:'🌍 Sommet climatique — marchés volatils +25%',       crops:null,                                               m:1.25, crash:false},
  {txt:'🌿 Boom cosmétique — argan et karité +70%',          crops:['argan','shea','moringa','baobab'],                m:1.70, crash:false},
  {txt:'🍵 Mode rooibos mondiale — rooibos +55%',            crops:['rooibos','hibiscus','kola'],                      m:1.55, crash:false},
  {txt:'🌾 Aide alimentaire — mil et sorgho demandés +30%',  crops:['millet','sorghum','teff','fonio'],                m:1.30, crash:false},
  // Normaux Océanie
  {txt:'🌰 Macadamia en vogue — noix premium +60%',          crops:['macadamia','wattleseed','bunya'],                 m:1.60, crash:false},
  {txt:'🔵 Superfruits australiens — davidson et munthari +75%',crops:['davidson','munthari','quandong'],              m:1.75, crash:false},
  // Pluies / global
  {txt:'🌧️ Pluies record — riz, maïs et manioc +30%',        crops:['rice','corn','manioc','yam'],                    m:1.30, crash:false},
  {txt:'❄️ Hiver précoce — café, cacao et vanille en tension', crops:['coffee','cacao','vanilla'],                    m:1.45, crash:false},
  {txt:'🌸 Spéculation safran — cours s\'envole +120%',       crops:['saffron'],                                        m:2.20, crash:false},
  {txt:'📉 Surproduction safran iranien — safran −60%',       crops:['saffron'],                                        m:0.40, crash:false},
  {txt:'🌸 Safran contrefait découvert — cours s\'effondre −70%', crops:['saffron'],                                    m:0.30, crash:true},
  {txt:'💰 Enchères mondiales — safran et vanille +90%',      crops:['saffron','vanilla'],                              m:1.90, crash:false},
  // CRASH
  {txt:'💥 CRASH — Surproduction mondiale : tout −50%',      crops:null,                                               m:0.50, crash:true},
  {txt:'🦟 Épidémie de ravageurs — légumes −60%',            crops:['carrot','tomato','pepper','eggplant','okra'],     m:0.40, crash:true},
  {txt:'📉 Crise financière — matières premières −45%',      crops:null,                                               m:0.55, crash:true},
  {txt:'🌊 Inondations — céréales et riz −55%',              crops:['wheat','rice','corn','barley','rye','millet'],    m:0.45, crash:true},
  {txt:'🧫 Contamination — café, cacao et vanille −65%',     crops:['coffee','cacao','vanilla','tea'],                 m:0.35, crash:true},
  {txt:'🏜️ Sécheresse Afrique — récoltes sahéliennes −50%',  crops:['millet','sorghum','teff','fonio','baobab'],      m:0.50, crash:true},
  {txt:'🌪️ Cyclone tropical — fruits exotiques −60%',        crops:['mango','coconut','banana','pineapple','papaya'], m:0.40, crash:true},
  {txt:'🧊 Grand gel — fruits européens −45%',               crops:['grape','apple','pear','cherry','peach'],          m:0.55, crash:true},
  {txt:'🐀 Infestation — épices asiatiques −55%',            crops:['pepper','ginger','cardamom','clove','wasabi'],    m:0.45, crash:true},
  {txt:'🌋 Éruption — Océanie paralysée −60%',               crops:['macadamia','davidson','munthari','feijoa'],       m:0.40, crash:true},
];

const BOOSTS = [
  {id:'water_prem', nm:'Hormone de croissance ×5', ico:'⚗️', pr:0.30, effect:'speed', val:0.20, qty:5},
  {id:'fert_boost', nm:'Engrais premium ×3',       ico:'🌿', pr:0.50, effect:'yield', val:0.35, qty:3},
  {id:'pesticide',  nm:'Pesticide ×1',             ico:'🛡️', pr:0.20, effect:'pest',  val:2.0,  qty:1},
];

const INIT_SEED = {id:'init', nm:'Graine spéciale', ico:'✨', pr:0, gMs:180000, hMs:120000, bv:0, reg:'Init'};

// ===== XP / NIVEAUX =====
const LEVEL_TABLE = [
  {level:1,  xpRequired:0,    title:'Semeur',       color:'#7eb87a', unlocksSeeds:[]},
  {level:2,  xpRequired:50,   title:'Jardinier',    color:'#8eff5a', unlocksSeeds:['grape','onion','sunflower']},
  {level:3,  xpRequired:150,  title:'Cultivateur',  color:'#ffcc22', unlocksSeeds:['rice','pepper','eggplant','bamboo']},
  {level:4,  xpRequired:350,  title:'Agriculteur',  color:'#5599ff', unlocksSeeds:['avocado','coconut','mango','corn']},
  {level:5,  xpRequired:700,  title:'Fermier',      color:'#aa44ff', unlocksSeeds:['coffee','cacao','tea','jasmine']},
  {level:6,  xpRequired:1200, title:'Expert',       color:'#ff8844', unlocksSeeds:['truffle','lavender','vanilla','wasabi']},
  {level:7,  xpRequired:2000, title:'Maître',       color:'#44ffdd', unlocksSeeds:['saffron','argan','maple','dragon']},
  {level:8,  xpRequired:3500, title:'Grand Maître', color:'#ff88cc', unlocksSeeds:['acai','cardamom','macadamia','davidson']},
  {level:9,  xpRequired:5500, title:'Légende',      color:'#ffe882', unlocksSeeds:['clove','baobab','truffle','saffron']},
  {level:10, xpRequired:9000, title:'Dieu de la Terre', color:'#ffffff', unlocksSeeds:[]},
];

// XP par action
const XP_REWARDS = {
  harvest: 10,    // récolte normale
  sell: 5,        // vente
  buy_plot: 20,   // achat parcelle
  mission: 50,    // mission complétée
  rare_sell: 25,  // vente d'une plante rare (bv > 5)
};

function getLevel(xp) {
  let lvl = LEVEL_TABLE[0];
  for (const l of LEVEL_TABLE) {
    if (xp >= l.xpRequired) lvl = l;
    else break;
  }
  return lvl;
}

function addXP(state, amount, username, socketId) {
  if (!state.xp) state.xp = 0;
  if (!state.level) state.level = 1;
  const oldLevel = state.level;
  state.xp += amount;
  const newLvl = getLevel(state.xp);
  state.level = newLvl.level;
  if (newLvl.level > oldLevel) {
    // Level up!
    logState(state, '🎉 NIVEAU ' + newLvl.level + ' — ' + newLvl.title + ' ! Nouvelles graines débloquées !', 'ok');
    if (socketId) io.to(socketId).emit('level_up', { level: newLvl.level, title: newLvl.title, color: newLvl.color, unlocksSeeds: newLvl.unlocksSeeds });
  }
}

// ===== MISSIONS JOURNALIÈRES =====
const MISSION_TEMPLATES = [
  { id:'harvest_wheat',   txt:'Récolte 3 Blés',                  crop:'wheat',      qty:3,   reward:0.05, xp:30  },
  { id:'harvest_carrot',  txt:'Récolte 5 Carottes',              crop:'carrot',     qty:5,   reward:0.08, xp:40  },
  { id:'harvest_tomato',  txt:'Récolte 3 Tomates',               crop:'tomato',     qty:3,   reward:0.12, xp:50  },
  { id:'harvest_rice',    txt:'Récolte 4 Riz',                   crop:'rice',       qty:4,   reward:0.10, xp:45  },
  { id:'harvest_corn',    txt:'Récolte 3 Maïs',                  crop:'corn',       qty:3,   reward:0.09, xp:40  },
  { id:'harvest_potato',  txt:'Récolte 5 Pommes de terre',       crop:'potato',     qty:5,   reward:0.07, xp:35  },
  { id:'harvest_banana',  txt:'Récolte 4 Bananes',               crop:'banana',     qty:4,   reward:0.10, xp:45  },
  { id:'harvest_coffee',  txt:'Récolte 2 Cafés',                 crop:'coffee',     qty:2,   reward:0.25, xp:70  },
  { id:'harvest_grape',   txt:'Récolte 3 Raisins',               crop:'grape',      qty:3,   reward:0.18, xp:60  },
  { id:'harvest_mango',   txt:'Récolte 2 Mangues',               crop:'mango',      qty:2,   reward:0.15, xp:55  },
  { id:'sell_any',        txt:'Vends pour 0.20 USDC ou plus',    crop:null,         qty:0.20,reward:0.06, xp:30, type:'sell_value' },
  { id:'sell_big',        txt:'Vends pour 0.50 USDC ou plus',    crop:null,         qty:0.50,reward:0.15, xp:60, type:'sell_value' },
  { id:'plant_3',         txt:'Plante 3 cultures',               crop:null,         qty:3,   reward:0.08, xp:40, type:'plant_count' },
  { id:'harvest_5',       txt:'Récolte 5 cultures (toutes)',     crop:null,         qty:5,   reward:0.12, xp:55, type:'harvest_count' },
];

function todayStr() {
  const d = new Date();
  return d.getFullYear() + '-' + (d.getMonth()+1) + '-' + d.getDate();
}

function generateDailyMissions(state) {
  const today = todayStr();
  if (state.dailyMissionsDate === today && state.dailyMissions && state.dailyMissions.length === 3) return;
  // Choisir 3 missions au hasard
  const shuffled = MISSION_TEMPLATES.slice().sort(() => Math.random() - 0.5);
  state.dailyMissions = shuffled.slice(0, 3).map(m => ({
    ...m,
    progress: 0,
    done: false,
    claimed: false,
  }));
  state.dailyMissionsDate = today;
}

function checkMissions(state, action, data, username, socketId) {
  if (!state.dailyMissions) return;
  generateDailyMissions(state); // s'assure que les missions du jour sont à jour
  state.dailyMissions.forEach(m => {
    if (m.done) return;
    if (action === 'harvest' && m.type !== 'sell_value' && m.type !== 'plant_count') {
      if (!m.type || m.type === 'harvest_count') {
        if (!m.crop) m.progress = (m.progress||0)+1;
        else if (m.crop === data.crop) m.progress = (m.progress||0)+1;
      }
    }
    if (action === 'sell' && m.type === 'sell_value') {
      m.progress = (m.progress||0) + (data.net||0);
    }
    if (action === 'plant' && m.type === 'plant_count') {
      m.progress = (m.progress||0)+1;
    }
    if (!m.done && m.progress >= m.qty) {
      m.done = true;
      logState(state, '🎯 Mission complétée : ' + m.txt + ' ! Récupère ta récompense !', 'ok');
      if (socketId) io.to(socketId).emit('mission_done', { mission: m });
    }
  });
}

// ===== ENCHÈRES PUBLIQUES =====
// auctions[auctionId] = { id, seller, seedId, seedNm, seedIco, qty, startPrice, currentPrice, highestBidder, endsAt, bids, status }
const auctions = {};

function cleanExpiredAuctions() {
  const now = Date.now();
  Object.values(auctions).forEach(a => {
    if (a.status !== 'open') return;
    if (now < a.endsAt) return;
    a.status = 'ended';
    // Payer le gagnant et le vendeur
    if (a.highestBidder) {
      const winnerSess = getSocketByUsername(a.highestBidder);
      const sellerSess = getSocketByUsername(a.seller);
      // Créditer le vendeur
      const sellerState = Object.values(playerStates).find((s,i) => {
        const sName = Object.values(sessions).find(se => se.playerId === Object.keys(playerStates)[i]);
        return sName && sName.username === a.seller;
      });
      // Chercher par username dans sessions
      const sellerSession = Object.values(sessions).find(s => s.username === a.seller);
      if (sellerSession) {
        const ss = playerStates[sellerSession.playerId];
        if (ss) {
          const fee = f4(a.currentPrice * COM);
          const net = f4(a.currentPrice - fee);
          ss.wallet = f4(ss.wallet + net);
          ss.earned = f4(ss.earned + net);
          logState(ss, '🔨 Enchère gagnée par ' + a.highestBidder + ' — +'+ net +' USDC', 'pos');
          if (sellerSess) io.to(sellerSess.socketId).emit('state_update', { state: ss });
        }
      }
      // Donner les graines au gagnant
      const winnerSession = Object.values(sessions).find(s => s.username === a.highestBidder);
      if (winnerSession) {
        const ws = playerStates[winnerSession.playerId];
        if (ws) {
          if (!ws.harvested[a.seedId]) ws.harvested[a.seedId] = { qty: 0 };
          ws.harvested[a.seedId].qty += a.qty;
          logState(ws, '🔨 Tu as remporté l\'enchère : ' + a.qty + '× ' + a.seedNm + ' !', 'ok');
          if (winnerSess) io.to(winnerSess.socketId).emit('state_update', { state: ws });
        }
      }
      io.emit('auction_ended', { auctionId: a.id, winner: a.highestBidder, finalPrice: a.currentPrice, seedNm: a.seedNm });
    } else {
      // Personne n'a enchéri — rendre les graines au vendeur
      const sellerSession = Object.values(sessions).find(s => s.username === a.seller);
      if (sellerSession) {
        const ss = playerStates[sellerSession.playerId];
        if (ss) {
          if (!ss.harvested[a.seedId]) ss.harvested[a.seedId] = { qty: 0 };
          ss.harvested[a.seedId].qty += a.qty;
          logState(ss, '🔨 Enchère expirée sans enchère — graines récupérées', 'neg');
          const sellerSess = getSocketByUsername(a.seller);
          if (sellerSess) io.to(sellerSess.socketId).emit('state_update', { state: ss });
        }
      }
      io.emit('auction_ended', { auctionId: a.id, winner: null, finalPrice: 0, seedNm: a.seedNm });
    }
  });
}

// ===== PRÊTS ENTRE JOUEURS =====
// loans stockés dans l'état joueur (state.loans / state.loansSent)

// ===== GRAINES EXCLUSIVES COOPERATIVES =====
const COOP_SEEDS = [
  {id:'coop_aureum',    nm:'Blé Doré',         ico:'🌟', pr:0.80,  gMs:600000,    hMs:240000,   bv:2.80,  desc:'Hybride légendaire, cultivé uniquement en coopérative'},
  {id:'coop_crystal',  nm:'Rose Cristal',      ico:'💎', pr:1.50,  gMs:1800000,   hMs:600000,   bv:6.20,  desc:'Fleur aux pétales de cristal, pousse en symbiose'},
  {id:'coop_moon',     nm:'Champignon Lunaire',ico:'🌙', pr:2.00,  gMs:3600000,   hMs:1200000,  bv:9.50,  desc:'Pousse uniquement sous la lumière collective des équipes'},
  {id:'coop_dragon',   nm:'Piment Dragon',     ico:'🔥', pr:1.20,  gMs:900000,    hMs:360000,   bv:4.80,  desc:'Variété mythique qui nécessite plusieurs mains expertes'},
  {id:'coop_aurora',   nm:'Baie Aurore',       ico:'🌈', pr:3.00,  gMs:7200000,   hMs:2400000,  bv:14.40, desc:'Fruit rarissime aux reflets irisés, secret de guilde'},
  {id:'coop_obsidian', nm:'Truffe Obsidienne', ico:'⚫', pr:4.00,  gMs:14400000,  hMs:4800000,  bv:22.00, desc:'La plus précieuse des truffes, pousse en profondeur collective'},
  {id:'coop_jade',     nm:'Melon de Jade',     ico:'🟢', pr:1.80,  gMs:2700000,   hMs:900000,   bv:7.60,  desc:'Fruit sacré qui requiert la sagesse de plusieurs agriculteurs'},
  {id:'coop_phoenix',  nm:'Safran Phénix',     ico:'🦅', pr:5.00,  gMs:21600000,  hMs:7200000,  bv:28.50, desc:'Épice légendaire renaissant des cendres de la coopération'},
];

// ===== FERMES COOPERATIVES =====
// coopFarms[farmId] = { id, name, leader, members, invites, plots, harvested, logs, createdAt }
const coopFarms = {};

// Boucle pour faire pousser les cultures coop
setInterval(() => {
  const now = Date.now();
  Object.values(coopFarms).forEach(farm => {
    let changed = false;
    farm.plots.forEach(p => {
      if (!p.planted || p.st === 'empty' || p.st === 'ready' || p.st === 'rotting') return;
      const seed = COOP_SEEDS.find(s => s.id === p.crop);
      if (!seed) return;
      const el = now - p.planted;
      if (p.st === 'growing' && el >= seed.gMs) {
        p.st = 'ready'; changed = true;
        farm.logs.unshift({ t: new Date().toLocaleTimeString('fr'), txt: seed.ico + ' ' + seed.nm + ' est prête à récolter !', cls:'ok' });
        if (farm.logs.length > 50) farm.logs.pop();
      } else if (p.st === 'ready' && el >= seed.gMs + seed.hMs) {
        p.st = 'rotting'; changed = true;
        farm.logs.unshift({ t: new Date().toLocaleTimeString('fr'), txt: seed.ico + ' ' + seed.nm + ' a pourri !', cls:'neg' });
        if (farm.logs.length > 50) farm.logs.pop();
      }
    });
    if (changed) {
      farm.members.forEach(m => {
        const s = Object.values(sessions).find(sess => sess.username === m);
        if (s) io.to(s.socketId).emit('coop_update', farm);
      });
    }
  });
}, 5000);


// ===== ÉTAT GLOBAL SERVEUR =====
const globalMarket = {};
SEEDS.forEach(s => { globalMarket[s.id] = s.bv * (0.93 + Math.random() * 0.14); });

// ===== PRESSION OFFRE/DEMANDE PAR GRAINE =====
// supplyPressure[seedId] = valeur entre -1.0 et +0.30
//   négatif  → surplus de ventes → prix baisse (peut aller à -1.0 = -100%)
//   positif  → rareté (peu de ventes) → prix monte (max +0.30 = +30%)
const supplyPressure = {};
SEEDS.forEach(s => { supplyPressure[s.id] = 0; }); // 0 = neutre au démarrage

let globalEvent  = null;
let globalCrash  = false;
let serverTick   = 0;

// Sessions actives {socketId: {playerId, username, socketId}}
const sessions = {};

// Tokens de reconnexion automatique {token: {playerId, username, expiresAt}}
const reconnectTokens = {};

function generateToken() {
  return Math.random().toString(36).slice(2) + Date.now().toString(36) + Math.random().toString(36).slice(2);
}

// Couleurs de pseudo par joueur {username: color}
const playerColors = {};

// Cache états joueurs {playerId: playerState}
const playerStates = {};

// Chat global history (last 100 messages)
const globalChatHistory = [];

// Chat privé {key: [{from,to,text,ts,avatar,nameColor}]}
const privateMessages = {};

// Avatars en mémoire {username: base64DataUrl}
const playerAvatars = {};

// ===== SYSTÈME D'AMIS — PERSISTÉ DANS SUPABASE =====
// friendRequests[toUsername] = [{from, createdAt}]  (en mémoire uniquement, volatil mais acceptable)
const friendRequests = {};

// ---- Helpers Supabase pour les amitiés ----
async function areFriends(a, b) {
  const [u1, u2] = [a, b].sort();
  try {
    const rows = await sbFetch(`friendships?user1=eq.${encodeURIComponent(u1)}&user2=eq.${encodeURIComponent(u2)}&select=user1`);
    return rows && rows.length > 0;
  } catch(e) { return false; }
}

async function addFriendship(a, b) {
  const [u1, u2] = [a, b].sort();
  try {
    // Upsert pour éviter les doublons
    await sbFetch('friendships', 'POST', { user1: u1, user2: u2 });
  } catch(e) { console.error('addFriendship error:', e); }
}

async function removeFriendship(a, b) {
  const [u1, u2] = [a, b].sort();
  try {
    await sbFetch(`friendships?user1=eq.${encodeURIComponent(u1)}&user2=eq.${encodeURIComponent(u2)}`, 'DELETE');
  } catch(e) { console.error('removeFriendship error:', e); }
}

async function getFriendsOf(username) {
  try {
    const enc = encodeURIComponent(username);
    const [asU1, asU2] = await Promise.all([
      sbFetch(`friendships?user1=eq.${enc}&select=user2`),
      sbFetch(`friendships?user2=eq.${enc}&select=user1`)
    ]);
    const friends = [];
    if (asU1) asU1.forEach(r => friends.push(r.user2));
    if (asU2) asU2.forEach(r => friends.push(r.user1));
    return friends;
  } catch(e) { return []; }
}

function getPendingRequestsFor(username) {
  return (friendRequests[username] || []);
}

// Find socket of a player by username
function getSocketByUsername(username) {
  return Object.values(sessions).find(s => s.username === username);
}

// ===== UTILITAIRES =====
function f4(n) { return parseFloat(parseFloat(n).toFixed(4)); }

function hashPass(p) {
  let h = 0;
  for (let i = 0; i < p.length; i++) { h = ((h << 5) - h) + p.charCodeAt(i); h |= 0; }
  return 'tc_' + Math.abs(h).toString(36) + '_' + p.length;
}

function seedCost(s) {
  const imp = s.reg !== 'Europe' && s.reg !== 'Init' ? s.pr * IMPORT_RATE : 0;
  return { base: s.pr, imp, total: s.pr + imp };
}

function newPlayerState() {
  const plots = [];
  plots.push({id:0, st:'init', crop:null, planted:null});
  for (let i = 1; i < 10; i++) plots.push({id:i, st:'locked', crop:null, planted:null});
  return {
    wallet: 0.05, earned: 0, fees: 0, spent: 0,
    inv: {pest:0},
    boosts: {speed:0, yield:0, pest:0},
    plotBoosts: {},
    plots,
    harvested: {},
    logs: [],
    transactions: [],
    initDone: false,
    plantsCount: {},
    unlockedMutations: [],
    // XP / Niveaux
    xp: 0,
    level: 1,
    // Missions journalières
    dailyMissions: [],
    dailyMissionsDate: '',
    // Prêts
    loans: [],      // prêts reçus [{id,from,amount,interest,dueAt,accepted}]
    loansSent: [],  // prêts envoyés [{id,to,amount,interest,dueAt,status}]
    createdAt: Date.now()
  };
}

function logState(state, txt, cls) {
  const now = new Date();
  const t = [now.getHours(), now.getMinutes(), now.getSeconds()]
    .map(x => String(x).padStart(2,'0')).join(':');
  state.logs.unshift({t, txt, cls: cls || ''});
  if (state.logs.length > 120) state.logs.pop();
}

function logTxState(state, type, desc, amt) {
  const now = new Date();
  const t = [now.getHours(), now.getMinutes(), now.getSeconds()]
    .map(x => String(x).padStart(2,'0')).join(':');
  state.transactions.unshift({t, type, desc, amt});
  if (state.transactions.length > 100) state.transactions.pop();
}

// ===== SAVE/LOAD SUPABASE =====
async function loadPlayerState(playerId) {
  if (!playerId) return null;
  if (playerStates[playerId]) return playerStates[playerId];
  try {
    const rows = await sbFetch(`saves?player_id=eq.${encodeURIComponent(playerId)}&select=save_data`);
    if (rows && rows.length && rows[0].save_data) {
      const state = rows[0].save_data;
      // Sanity-check required fields
      if (!Array.isArray(state.plots)) state.plots = [];
      if (!state.inv) state.inv = { pest: 0 };
      if (!state.boosts) state.boosts = { speed: 0, yield: 0, pest: 0 };
      if (!state.plotBoosts) state.plotBoosts = {};
      if (!state.harvested) state.harvested = {};
      if (!state.logs) state.logs = [];
      if (!state.transactions) state.transactions = [];
      if (!state.plantsCount) state.plantsCount = {};
      if (!state.unlockedMutations) state.unlockedMutations = [];
      // Migration nouveaux champs
      if (state.xp === undefined) state.xp = 0;
      if (state.level === undefined) state.level = 1;
      if (!state.dailyMissions) state.dailyMissions = [];
      if (!state.dailyMissionsDate) state.dailyMissionsDate = '';
      if (!state.loans) state.loans = [];
      if (!state.loansSent) state.loansSent = [];
      playerStates[playerId] = state;
      return state;
    }
  } catch(e) { console.error('loadPlayerState error:', e); }
  return null;
}

async function persistPlayerState(playerId, username, state) {
  if (!playerId || !state) return;
  const plotsOwned = Array.isArray(state.plots) ? state.plots.filter(p => p.st !== 'locked').length : 0;
  const payload = {
    player_id:    playerId,
    username,
    save_data:    state,
    wallet:       f4(state.wallet || 0),
    plots_owned:  plotsOwned,
    total_earned: f4(state.earned || 0),
    updated_at:   new Date().toISOString()
  };
  try {
    // Use upsert via PATCH first; if 0 rows affected, POST
    const existing = await sbFetch(`saves?player_id=eq.${encodeURIComponent(playerId)}&select=player_id`);
    if (existing && existing.length) {
      await sbFetch(`saves?player_id=eq.${encodeURIComponent(playerId)}`, 'PATCH', payload);
    } else {
      await sbFetch('saves', 'POST', payload);
    }
  } catch(e) { console.error('persistPlayerState error:', e); }
}

// ===== MARCHÉ GLOBAL — FLUCTUATION =====
function fluctuateMarket() {
  SEEDS.forEach(s => {
    // Le safran a une volatilité spéciale — très capricieux sur le marché
    const isSaffron = s.id === 'saffron';
    const baseDrift = isSaffron ? 0.45 : 0.16; // safran: drift 3× plus fort
    const drift = (Math.random() - 0.52) * baseDrift;
    const cur   = globalMarket[s.id] || s.bv;
    const costTotal = s.reg !== 'Europe' ? s.pr * 1.25 : s.pr;

    const evActive  = globalEvent && (globalEvent.crops === null || globalEvent.crops.includes(s.id));
    const evMult    = evActive ? globalEvent.m : 1;
    const ceiling = isSaffron
      ? costTotal * 2.50 * Math.max(evMult, 1)  // safran peut monter jusqu'à +150%
      : costTotal * 1.30 * Math.max(evMult, 1);
    const floor = costTotal * 0.001;

    let next = cur * (1 + drift);
    // Le safran revient moins vite vers sa valeur de base (plus erratique)
    const meanReversion = isSaffron ? 0.01 : 0.04;
    next = next + (s.bv - next) * meanReversion;

    if (evActive) {
      const target = (s.bv * evMult);
      next = next + (target - next) * 0.25;
    }

    // ── Pression offre/demande joueurs ──
    const sp = supplyPressure[s.id] || 0;

    if (sp < 0.30) {
      supplyPressure[s.id] = Math.min(0.30, sp + 0.002);
    }

    const pressureEffect = (supplyPressure[s.id] || 0) * 0.14;
    next = next * (1 + pressureEffect);

    // Décroissance naturelle vers 0 si surplus (côté négatif seulement)
    if (supplyPressure[s.id] < 0) {
      supplyPressure[s.id] *= 0.92; // récupère de -8% par tick
      if (supplyPressure[s.id] > -0.005) supplyPressure[s.id] = 0;
    }

    globalMarket[s.id] = Math.min(ceiling, Math.max(floor, next));
  });
}

// ===== CHOC IMMÉDIAT DU MARCHÉ =====
function applyEventShock(ev) {
  SEEDS.forEach(s => {
    const affected = ev.crops === null || ev.crops.includes(s.id);
    if (!affected) return;
    const costTotal = s.reg !== 'Europe' ? s.pr * 1.25 : s.pr;
    const ceiling = costTotal * 1.30 * Math.max(ev.m, 1);
    const floor = costTotal * 0.001;
    const cur       = globalMarket[s.id] || s.bv;
    const target    = s.bv * ev.m;
    const shocked   = cur + (target - cur) * 0.60;
    globalMarket[s.id] = Math.min(ceiling, Math.max(floor, shocked));
  });
  io.emit('market_update', { market: globalMarket, event: globalEvent, crash: globalCrash, supplyPressure });
}

// ===== ÉVÉNEMENTS GLOBAUX =====
function maybeGlobalEvent() {
  if (globalEvent) return;
  const roll = Math.random();
  if (roll < 0.05) {
    const crashEvs = EVENTS.filter(e => e.crash);
    globalEvent = crashEvs[Math.floor(Math.random() * crashEvs.length)];
    globalCrash = true;
    io.emit('global_event', { event: globalEvent, crash: true });
    console.log('🚨 CRASH:', globalEvent.txt);
    applyEventShock(globalEvent);
    setTimeout(() => {
      globalEvent = null; globalCrash = false;
      io.emit('global_event', { event: null, crash: false });
    }, 60000);
  } else if (roll < 0.15) {
    const normalEvs = EVENTS.filter(e => !e.crash);
    globalEvent = normalEvs[Math.floor(Math.random() * normalEvs.length)];
    globalCrash = false;
    io.emit('global_event', { event: globalEvent, crash: false });
    console.log('📢 Événement:', globalEvent.txt);
    applyEventShock(globalEvent);
    setTimeout(() => {
      globalEvent = null;
      io.emit('global_event', { event: null, crash: false });
    }, 45000);
  }
}

// ===== MISE À JOUR CULTURES =====
function updateAllCrops() {
  const now = Date.now();
  Object.entries(playerStates).forEach(([playerId, state]) => {
    if (!state || !Array.isArray(state.plots)) return;
    let changed = false;
    const cropAlerts = [];

    state.plots.forEach(p => {
      if (!p || !p.planted || p.st === 'locked' || p.st === 'empty' || p.st === 'rotting') return;
      const s = p.crop === 'init' ? INIT_SEED : SEEDS.find(x => x.id === p.crop);
      if (!s) return;
      const gMs = p.realGMs || s.gMs;
      const hMs = p.realHMs || s.hMs;
      const el  = now - p.planted;

      if (p.st === 'growing' && el >= gMs) {
        p.st = 'ready';
        changed = true;
        cropAlerts.push({ type: 'ready', msg: s.nm + ' prête à récolter !', plot: p.id });
        logState(state, s.nm + ' prête — parcelle ' + (p.id + 1), 'inf');
      } else if (p.st === 'ready' && el >= gMs + hMs) {
        p.st = 'rotting';
        changed = true;
        cropAlerts.push({ type: 'rotting', msg: s.nm + ' a pourri !', plot: p.id });
        logState(state, s.nm + ' a pourri — parcelle ' + (p.id + 1), 'neg');
      }
    });

    if (changed) {
      const sess = Object.values(sessions).find(s => s.playerId === playerId);
      if (sess) {
        io.to(sess.socketId).emit('state_update', { state, alerts: cropAlerts });
      }
    }
  });
}

// ===== BOUCLE SERVEUR =====
setInterval(() => {
  serverTick++;

  updateAllCrops();

  if (serverTick % 10 === 0) {
    fluctuateMarket();
    io.emit('market_update', { market: globalMarket, event: globalEvent, crash: globalCrash, supplyPressure });
    cleanExpiredAuctions();
  }

  if (serverTick % 30 === 0) {
    maybeGlobalEvent();
  }

  if (serverTick % 60 === 0) {
    Object.values(sessions).forEach(sess => {
      const state = playerStates[sess.playerId];
      if (state) persistPlayerState(sess.playerId, sess.username, state);
    });
  }

}, 1000);

// ===== WEBSOCKET HANDLERS =====
io.on('connection', (socket) => {
  console.log('🔌 Connexion:', socket.id);

  // ---------- INSCRIPTION ----------
  socket.on('register', async ({ username, password }) => {
    if (!username || !password || username.length < 2 || password.length < 4) {
      return socket.emit('auth_error', 'Données invalides.');
    }
    if (!/^[a-zA-Z0-9_\-]+$/.test(username)) {
      return socket.emit('auth_error', 'Pseudo invalide (lettres, chiffres, _ et - uniquement).');
    }
    try {
      const existing = await sbFetch(`players?username=eq.${encodeURIComponent(username)}&select=id`);
      if (existing && existing.length) return socket.emit('auth_error', 'Ce pseudo est déjà utilisé.');

      const res = await sbFetch('players', 'POST', { username, password_hash: hashPass(password) });
      if (!res || res.error || !res[0]) return socket.emit('auth_error', 'Erreur lors de la création.');

      const player = res[0];
      const state  = newPlayerState();
      playerStates[player.id] = state;
      sessions[socket.id] = { playerId: player.id, username, socketId: socket.id };
      await persistPlayerState(player.id, username, state);

      const token = generateToken();
      reconnectTokens[token] = { playerId: player.id, username, expiresAt: Date.now() + 7 * 24 * 3600000 };

      socket.emit('auth_ok', {
        username, playerId: player.id,
        state, market: globalMarket,
        event: globalEvent, crash: globalCrash,
        friends: [],
        pendingRequests: [],
        sessionToken: token,
        chatHistory: globalChatHistory.slice(-60),
        supplyPressure
      });
      console.log('✅ Nouveau joueur:', username);
    } catch(e) {
      socket.emit('auth_error', 'Erreur serveur.');
    }
  });

  // ---------- CONNEXION ----------
  socket.on('login', async ({ username, password }) => {
    try {
      const rows = await sbFetch(`players?username=eq.${encodeURIComponent(username)}&select=id,password_hash`);
      if (!rows || !rows.length) return socket.emit('auth_error', 'Compte introuvable.');
      const player = rows[0];
      if (player.password_hash !== hashPass(password)) return socket.emit('auth_error', 'Mot de passe incorrect.');

      let state = await loadPlayerState(player.id);
      if (!state) {
        state = newPlayerState();
        playerStates[player.id] = state;
      }

      sessions[socket.id] = { playerId: player.id, username, socketId: socket.id };

      // Build friend list with stats
      const friendNames = await getFriendsOf(username);
      const friendsData = await buildFriendsData(friendNames);

      const token = generateToken();
      reconnectTokens[token] = { playerId: player.id, username, expiresAt: Date.now() + 7 * 24 * 3600000 };

      socket.emit('auth_ok', {
        username, playerId: player.id,
        state, market: globalMarket,
        event: globalEvent, crash: globalCrash,
        friends: friendsData,
        pendingRequests: getPendingRequestsFor(username),
        sessionToken: token,
        chatHistory: globalChatHistory.slice(-60),
        avatar: playerAvatars[username] || null,
        onlinePlayers: Object.values(sessions).map(s => s.username),
        supplyPressure
      });
      // Broadcast updated player list
      io.emit('players_online', { count: Object.keys(sessions).length, usernames: Object.values(sessions).map(s => s.username) });
      console.log('🔑 Connexion:', username);
    } catch(e) {
      socket.emit('auth_error', 'Erreur serveur.');
    }
  });

  // ---------- PROFIL PUBLIC ----------
  socket.on('get_player_profile', async ({ username }) => {
    try {
      const rows = await sbFetch(`saves?username=eq.${encodeURIComponent(username)}&select=username,wallet,plots_owned,total_earned,updated_at,save_data`);
      if (!rows || !rows.length) {
        return socket.emit('player_profile', { username, notFound: true });
      }
      const r = rows[0];
      const saveData = r.save_data || {};
      const totalHarvests = saveData.transactions
        ? saveData.transactions.filter(t => t.type === 'harvest').length
        : 0;
      socket.emit('player_profile', {
        username: r.username,
        wallet:   r.wallet || 0,
        earned:   r.total_earned || 0,
        plots:    r.plots_owned || 0,
        harvests: totalHarvests,
        created_at: saveData.createdAt || null
      });
    } catch(e) {
      socket.emit('player_profile', { username, notFound: true });
    }
  });

  // ---------- DEMANDE D'AMI ----------
  socket.on('friend_request', async ({ to }) => {
    const sess = sessions[socket.id];
    if (!sess) return;
    const from = sess.username;
    if (from === to) return socket.emit('friend_error', 'Vous ne pouvez pas vous ajouter vous-même.');
    if (await areFriends(from, to)) return socket.emit('friend_error', 'Vous êtes déjà amis.');

    // Check if target exists
    try {
      const rows = await sbFetch(`players?username=eq.${encodeURIComponent(to)}&select=id`);
      if (!rows || !rows.length) return socket.emit('friend_error', 'Joueur introuvable : ' + to);
    } catch(e) {
      return socket.emit('friend_error', 'Erreur serveur.');
    }

    // Check pending requests
    if (!friendRequests[to]) friendRequests[to] = [];
    const already = friendRequests[to].find(r => r.from === from);
    if (already) return socket.emit('friend_error', 'Demande déjà envoyée à ' + to + '.');

    // If 'to' already sent a request to 'from', auto-accept
    const reverseIdx = (friendRequests[from] || []).findIndex(r => r.from === to);
    if (reverseIdx >= 0) {
      // Auto accept
      friendRequests[from].splice(reverseIdx, 1);
      await addFriendship(from, to);

      // Délai Supabase
      await new Promise(r => setTimeout(r, 300));

      // Notify both players
      const toSock   = getSocketByUsername(to);
      const fromSock = getSocketByUsername(from);

      const [fromFriends, toFriends] = await Promise.all([
        buildFriendsData(await getFriendsOf(from)),
        buildFriendsData(await getFriendsOf(to))
      ]);

      if (fromSock) {
        io.to(fromSock.socketId).emit('friends_update', { friends: fromFriends, pendingRequests: getPendingRequestsFor(from) });
        io.to(fromSock.socketId).emit('friend_accepted', { username: to });
      }
      if (toSock) {
        io.to(toSock.socketId).emit('friends_update', { friends: toFriends, pendingRequests: getPendingRequestsFor(to) });
        io.to(toSock.socketId).emit('friend_accepted', { username: from });
      }
      return;
    }

    // Add pending request
    friendRequests[to].push({ from, createdAt: Date.now() });

    // Notify sender
    socket.emit('friend_request_sent', { to });

    // Notify recipient if online
    const toSock = getSocketByUsername(to);
    if (toSock) {
      io.to(toSock.socketId).emit('friend_request_received', {
        from,
        pendingRequests: getPendingRequestsFor(to)
      });
    }
    console.log(`👥 Demande d'ami : ${from} → ${to}`);
  });

  // ---------- ACCEPTER DEMANDE D'AMI ----------
  socket.on('friend_accept', async ({ from }) => {
    const sess = sessions[socket.id];
    if (!sess) return;
    const to = sess.username;

    const idx = (friendRequests[to] || []).findIndex(r => r.from === from);

    // Fallback si la demande n'est plus en mémoire (ex: redémarrage serveur)
    // On vérifie que les deux joueurs existent et ne sont pas déjà amis
    if (idx < 0) {
      const alreadyFriends = await areFriends(from, to);
      if (alreadyFriends) return socket.emit('friend_error', 'Vous êtes déjà amis.');
      // Accepter quand même — la demande venait probablement d'avant un redémarrage
      console.log(`⚠ friend_accept sans demande en mémoire : ${from} → ${to}, acceptation directe`);
    } else {
      friendRequests[to].splice(idx, 1);
    }

    await addFriendship(from, to);

    // Petit délai pour laisser Supabase propager l'insertion
    await new Promise(r => setTimeout(r, 300));

    // Notify both players avec listes fraîches
    const toSock   = getSocketByUsername(to);
    const fromSock = getSocketByUsername(from);

    const [toFriends, fromFriends] = await Promise.all([
      buildFriendsData(await getFriendsOf(to)),
      buildFriendsData(await getFriendsOf(from))
    ]);

    if (toSock) {
      io.to(toSock.socketId).emit('friends_update', { friends: toFriends,   pendingRequests: getPendingRequestsFor(to) });
      io.to(toSock.socketId).emit('friend_accepted', { username: from });
    }
    if (fromSock) {
      io.to(fromSock.socketId).emit('friends_update', { friends: fromFriends, pendingRequests: getPendingRequestsFor(from) });
      io.to(fromSock.socketId).emit('friend_accepted', { username: to });
    }
    console.log(`✅ Amitié : ${from} ↔ ${to}`);
  });

  // ---------- REFUSER DEMANDE D'AMI ----------
  socket.on('friend_decline', async ({ from }) => {
    const sess = sessions[socket.id];
    if (!sess) return;
    const to = sess.username;

    if (friendRequests[to]) {
      friendRequests[to] = friendRequests[to].filter(r => r.from !== from);
    }
    try {
      const names = await getFriendsOf(to);
      const friends = await buildFriendsData(names);
      socket.emit('friends_update', { friends, pendingRequests: getPendingRequestsFor(to) });
    } catch(e) {
      socket.emit('friends_update', { friends: [], pendingRequests: getPendingRequestsFor(to) });
    }
    console.log(`❌ Demande refusée : ${from} → ${to}`);
  });

  // ---------- SUPPRIMER AMI ----------
  socket.on('friend_remove', async ({ username: targetUser }) => {
    const sess = sessions[socket.id];
    if (!sess) return;
    const me = sess.username;
    await removeFriendship(me, targetUser);

    // Notify self
    const friends = await buildFriendsData(await getFriendsOf(me));
    socket.emit('friends_update', { friends, pendingRequests: getPendingRequestsFor(me) });

    // Notify other if online
    const targetSock = getSocketByUsername(targetUser);
    if (targetSock) {
      const theirFriends = await buildFriendsData(await getFriendsOf(targetUser));
      io.to(targetSock.socketId).emit('friends_update', { friends: theirFriends, pendingRequests: getPendingRequestsFor(targetUser) });
    }
    console.log(`🗑 Amitié supprimée : ${me} ↔ ${targetUser}`);
  });

  // ---------- OBTENIR LISTE AMIS ----------
  socket.on('get_friends', async () => {
    const sess = sessions[socket.id];
    if (!sess) return;
    const me = sess.username;
    const friends = await buildFriendsData(await getFriendsOf(me));
    socket.emit('friends_update', { friends, pendingRequests: getPendingRequestsFor(me) });
  });

  // ---------- PLANTER ----------
  socket.on('plant', ({ plotId, seedId }) => {
    const sess  = sessions[socket.id];
    if (!sess) return socket.emit('game_error', 'Non authentifié.');
    const state = playerStates[sess.playerId];
    if (!state) return;

    const p = state.plots.find(x => x.id === plotId);
    if (!p || (p.st !== 'empty' && p.st !== 'init')) return socket.emit('game_error', 'Parcelle invalide.');

    if (p.st === 'init') {
      p.st = 'growing'; p.crop = 'init'; p.planted = Date.now();
      p.realGMs = INIT_SEED.gMs; p.realHMs = INIT_SEED.hMs;
      logState(state, 'Graine spéciale plantée — initiation en cours', 'inf');
      socket.emit('state_update', { state });
      return;
    }

    const s = SEEDS.find(x => x.id === seedId);
    if (!s) return socket.emit('game_error', 'Graine invalide.');
    const c = seedCost(s);
    if (state.wallet < c.total) return socket.emit('game_error', 'Solde insuffisant.');

    const pb = state.plotBoosts[plotId] || {};
    const speedBoost = (pb.speed || 0) > 0;
    const yieldBoost = (pb.yield || 0) > 0;
    const pestBoost  = (pb.pest  || 0) > 0;
    // Les boosts sont maintenant appliqués immédiatement lors de l'assignation (assign_boost)
    // et réinitialisés après la plantation pour être prêts pour la prochaine culture
    if (state.plotBoosts[plotId]) {
      state.plotBoosts[plotId] = {speed:0, yield:0, pest:0};
    }

    const realGMs = speedBoost ? s.gMs * (1 - BOOSTS.find(b => b.id==='water_prem').val) : s.gMs;
    const realHMs = pestBoost  ? s.hMs * 2 : s.hMs;

    state.wallet = f4(state.wallet - c.total);
    state.spent  = f4((state.spent || 0) + c.total);
    p.st = 'growing'; p.crop = seedId; p.planted = Date.now();
    p.realGMs = realGMs; p.realHMs = realHMs; p.yieldBoost = yieldBoost;

    // Track plant count for mutation unlocks
    if (!state.plantsCount) state.plantsCount = {};
    state.plantsCount[seedId] = (state.plantsCount[seedId] || 0) + 1;

    // Check mutation unlocks server-side
    if (!state.unlockedMutations) state.unlockedMutations = [];
    const MUTATIONS_SRV = [
      {id:'mut_wheat',      baseSeed:'wheat',      reqPlants:5},
      {id:'mut_carrot',     baseSeed:'carrot',     reqPlants:5},
      {id:'mut_tomato',     baseSeed:'tomato',     reqPlants:5},
      {id:'mut_rice',       baseSeed:'rice',       reqPlants:8},
      {id:'mut_corn',       baseSeed:'corn',       reqPlants:8},
      {id:'mut_coffee',     baseSeed:'coffee',     reqPlants:10},
      {id:'mut_grape',      baseSeed:'grape',      reqPlants:10},
      {id:'mut_mango',      baseSeed:'mango',      reqPlants:12},
      {id:'mut_banana',     baseSeed:'banana',     reqPlants:12},
      {id:'mut_avocado',    baseSeed:'avocado',    reqPlants:15},
      {id:'mut_cacao',      baseSeed:'cacao',      reqPlants:15},
      {id:'mut_pepper',     baseSeed:'pepper',     reqPlants:15},
      {id:'mut_bamboo',     baseSeed:'bamboo',     reqPlants:18},
      {id:'mut_tea',        baseSeed:'tea',        reqPlants:20},
      {id:'mut_coconut',    baseSeed:'coconut',    reqPlants:20},
      {id:'mut_vanilla',    baseSeed:'vanilla',    reqPlants:10},
      {id:'mut_saffron',    baseSeed:'saffron',    reqPlants:5},
      {id:'mut_truffle',    baseSeed:'truffle',    reqPlants:5},
      {id:'mut_wasabi',     baseSeed:'wasabi',     reqPlants:8},
      {id:'mut_argan',      baseSeed:'argan',      reqPlants:8},
    ];
    const mut = MUTATIONS_SRV.find(m => m.baseSeed === seedId);
    if (mut && state.plantsCount[seedId] >= mut.reqPlants && !state.unlockedMutations.includes(mut.id)) {
      state.unlockedMutations.push(mut.id);
    }

    logState(state, 'Plantation ' + s.nm + ' — −' + f4(c.total) + ' USDC', 'neg');
    logTxState(state, 'plant', s.ico + ' ' + s.nm + ' (Parcelle ' + (plotId+1) + ')', -c.total);
    checkMissions(state, 'plant', {}, sess.username, socket.id);

    socket.emit('state_update', { state });
  });

  // ---------- RÉCOLTER ----------
  socket.on('harvest', ({ plotId }) => {
    const sess  = sessions[socket.id];
    if (!sess) return;
    const state = playerStates[sess.playerId];
    if (!state) return;

    const p = state.plots.find(x => x.id === plotId);
    if (!p || (p.st !== 'ready' && p.st !== 'init')) return;

    if (p.crop === 'init') {
      p.st = 'empty'; p.crop = null; p.planted = null;
      state.initDone = true;
      logState(state, 'Initiation terminée — mode réel activé', 'inf');
      socket.emit('state_update', { state });
      return;
    }

    const s  = SEEDS.find(x => x.id === p.crop);
    if (!s) return;

    if (!state.harvested[s.id]) state.harvested[s.id] = {qty:0, yieldBoost:false};
    state.harvested[s.id].qty++;
    if (p.yieldBoost) state.harvested[s.id].yieldBoost = true;

    const mp  = globalMarket[s.id] || s.bv;
    const ev  = globalEvent && (globalEvent.crops === null || globalEvent.crops.includes(s.id));
    const cur = ev ? mp * globalEvent.m : mp;
    logState(state, 'Récolte ' + s.nm + ' — en inventaire. Prix actuel : ' + f4(cur) + ' USDC', 'inf');
    logTxState(state, 'harvest', s.ico + ' ' + s.nm + ' (Parcelle ' + (plotId+1) + ')', 0);

    // XP
    const xpAmt = s.bv >= 5 ? XP_REWARDS.rare_sell : XP_REWARDS.harvest;
    addXP(state, xpAmt, sess.username, socket.id);
    // Missions
    checkMissions(state, 'harvest', { crop: s.id }, sess.username, socket.id);
    // Générer missions du jour si pas encore fait
    generateDailyMissions(state);

    p.st = 'empty'; p.crop = null; p.planted = null; p.realGMs = null; p.realHMs = null; p.yieldBoost = false;
    socket.emit('state_update', { state });
  });

  // ---------- VENDRE ----------
  socket.on('sell', ({ seedId }) => {
    const sess  = sessions[socket.id];
    if (!sess) return;
    const state = playerStates[sess.playerId];
    if (!state) return;

    const inv = state.harvested[seedId];
    const qty = inv ? (inv.qty || 0) : 0;
    if (!qty) return socket.emit('game_error', 'Rien à vendre.');

    const s = SEEDS.find(x => x.id === seedId);
    if (!s) return socket.emit('game_error', 'Graine introuvable.');
    const mp  = globalMarket[s.id] || s.bv;
    const ev  = globalEvent && (globalEvent.crops === null || globalEvent.crops.includes(s.id));
    const eff = ev ? mp * globalEvent.m : mp;
    const yb  = inv.yieldBoost || false;
    const fertBoost = BOOSTS.find(b => b.id === 'fert_boost');
    const effWithBoost = (yb && fertBoost) ? eff * (1 + fertBoost.val) : eff;
    const gross = effWithBoost * qty;
    const fee   = gross * COM;
    const net   = gross - fee;

    state.wallet = f4(state.wallet + net);
    state.earned = f4(state.earned + net);
    state.fees   = f4((state.fees || 0) + fee);
    delete state.harvested[seedId];

    const pressureImpact = qty * 0.08;
    supplyPressure[s.id] = Math.max(-1.0, (supplyPressure[s.id] || 0) - pressureImpact);

    const shockPct = Math.min(0.15, qty * 0.04);
    const cur = globalMarket[s.id] || s.bv;
    const costTotal = s.reg !== 'Europe' ? s.pr * 1.25 : s.pr;
    const hardFloor  = costTotal * 0.001;
    globalMarket[s.id] = Math.max(hardFloor, cur * (1 - shockPct));

    logState(state, 'Vente ' + qty + '× ' + s.nm + ' — +' + f4(net) + ' USDC (comm. −' + f4(fee) + ')', net > 0 ? 'pos' : 'neg');
    logTxState(state, 'sell', qty + '× ' + s.ico + ' ' + s.nm, net);

    // XP + missions
    addXP(state, XP_REWARDS.sell, sess.username, socket.id);
    checkMissions(state, 'sell', { net }, sess.username, socket.id);

    socket.emit('state_update', { state });
    io.emit('market_update', { market: globalMarket, event: globalEvent, crash: globalCrash, supplyPressure });
  });

  // ---------- ACHETER PARCELLE ----------
  socket.on('buy_plot', ({ plotId }) => {
    const sess  = sessions[socket.id];
    if (!sess) return;
    const state = playerStates[sess.playerId];
    if (!state) return;

    const pr = plotId < PLOT_PRICES.length ? PLOT_PRICES[plotId] : parseFloat((PLOT_PRICES[9] + (plotId-9)*0.70).toFixed(2));
    if (state.wallet < pr) return socket.emit('game_error', 'Solde insuffisant.');
    const p = state.plots.find(x => x.id === plotId);
    if (!p || p.st !== 'locked') return;

    state.wallet = f4(state.wallet - pr);
    state.spent  = f4((state.spent || 0) + pr);
    p.st = 'empty';
    logState(state, 'Parcelle ' + (plotId+1) + ' achetée — −' + f4(pr) + ' USDC', 'neg');
    logTxState(state, 'unlock', '🏡 Parcelle ' + (plotId+1), -pr);
    addXP(state, XP_REWARDS.buy_plot, sess.username, socket.id);
    socket.emit('state_update', { state });
  });

  // ---------- ACHETER BOOST ----------
  socket.on('buy_boost', ({ boostId }) => {
    const sess  = sessions[socket.id];
    if (!sess) return;
    const state = playerStates[sess.playerId];
    if (!state) return;

    const b = BOOSTS.find(x => x.id === boostId);
    if (!b) return;
    if (state.wallet < b.pr) return socket.emit('game_error', 'Solde insuffisant.');

    state.wallet = f4(state.wallet - b.pr);
    state.spent  = f4((state.spent || 0) + b.pr);
    if (b.effect === 'pest') state.inv.pest += b.qty;
    else if (b.effect === 'speed') state.boosts.speed += b.qty;
    else if (b.effect === 'yield') state.boosts.yield += b.qty;

    logState(state, 'Boost acheté : ' + b.nm + ' — −' + f4(b.pr) + ' USDC', 'neg');
    logTxState(state, 'buy', 'Boost ' + b.nm, -b.pr);
    socket.emit('state_update', { state });
  });

  // ---------- ASSIGNER BOOST ----------
  socket.on('assign_boost', ({ boostId, plotId }) => {
    const sess  = sessions[socket.id];
    if (!sess) return;
    const state = playerStates[sess.playerId];
    if (!state) return;

    const b = BOOSTS.find(x => x.id === boostId);
    if (!b) return;

    // Vérifier que la parcelle a une culture plantée (pas vide, pas verrouillée)
    const targetPlot = state.plots.find(p => p.id === plotId);
    if (!targetPlot || (targetPlot.st !== 'growing' && targetPlot.st !== 'ready')) {
      return socket.emit('game_error', 'Vous devez d\'abord planter une culture sur cette parcelle.');
    }

    // Un seul boost par type par parcelle (usage unique)
    if (!state.plotBoosts[plotId]) state.plotBoosts[plotId] = {speed:0, yield:0, pest:0};
    if ((state.plotBoosts[plotId][b.effect] || 0) >= 1) {
      return socket.emit('game_error', 'Un boost ' + b.nm + ' est déjà actif sur cette parcelle. Les boosts sont à usage unique par culture.');
    }

    const stock = b.effect === 'pest' ? state.inv.pest : (b.effect === 'speed' ? state.boosts.speed : state.boosts.yield);
    if (stock <= 0) return socket.emit('game_error', 'Aucun boost disponible.');

    if (b.effect === 'pest') state.inv.pest--;
    else if (b.effect === 'speed') state.boosts.speed--;
    else if (b.effect === 'yield') state.boosts.yield--;

    // Appliquer immédiatement l'effet sur la culture en cours
    if (targetPlot.st === 'growing') {
      if (b.effect === 'speed') {
        const orig = targetPlot.realGMs || (SEEDS.find(s => s.id === targetPlot.crop) || {gMs:0}).gMs;
        targetPlot.realGMs = Math.round(orig * (1 - b.val));
        const elapsed = Date.now() - targetPlot.planted;
        targetPlot.planted = Date.now() - Math.round(elapsed / (1 - b.val));
      } else if (b.effect === 'pest') {
        const baseSeed = SEEDS.find(s => s.id === targetPlot.crop);
        if (baseSeed) targetPlot.realHMs = (targetPlot.realHMs || baseSeed.hMs) * 2;
      }
    }
    // yield boost : marqué sur plotBoosts, appliqué à la vente
    state.plotBoosts[plotId][b.effect] = 1;

    logState(state, 'Boost ' + b.nm + ' assigné à Parcelle ' + (plotId+1) + ' (usage unique)', 'inf');
    socket.emit('state_update', { state });
  });

  // ---------- VIDER PARCELLE POURRIE ----------
  socket.on('clear_plot', ({ plotId }) => {
    const sess  = sessions[socket.id];
    if (!sess) return;
    const state = playerStates[sess.playerId];
    if (!state) return;

    const p = state.plots.find(x => x.id === plotId);
    if (!p || p.st !== 'rotting') return;
    const s = SEEDS.find(x => x.id === p.crop) || INIT_SEED;
    logState(state, s.nm + ' perdue (pourriture) — parcelle ' + (plotId+1), 'neg');
    p.st = 'empty'; p.crop = null; p.planted = null;
    socket.emit('state_update', { state });
  });

  // ---------- CLASSEMENT ----------
  socket.on('get_leaderboard', async () => {
    try {
      const rows = await sbFetch('saves?select=username,wallet,plots_owned,total_earned,updated_at&order=total_earned.desc&limit=50');
      socket.emit('leaderboard', rows || []);
    } catch(e) {
      socket.emit('leaderboard', []);
    }
  });

  // ---------- RECONNEXION PAR TOKEN ----------
  socket.on('reconnect_token', async ({ token }) => {
    if (!token || !reconnectTokens[token]) return socket.emit('token_invalid');
    const td = reconnectTokens[token];
    if (Date.now() > td.expiresAt) {
      delete reconnectTokens[token];
      return socket.emit('token_invalid');
    }
    // Renouveler le token
    const newToken = generateToken();
    reconnectTokens[newToken] = { playerId: td.playerId, username: td.username, expiresAt: Date.now() + 7 * 24 * 3600000 };
    delete reconnectTokens[token];

    let state = await loadPlayerState(td.playerId);
    if (!state) { state = newPlayerState(); playerStates[td.playerId] = state; }
    sessions[socket.id] = { playerId: td.playerId, username: td.username, socketId: socket.id };
    const friendNames = await getFriendsOf(td.username);
    const friendsData = await buildFriendsData(friendNames);
    socket.emit('auth_ok', {
      username: td.username, playerId: td.playerId,
      state, market: globalMarket, event: globalEvent, crash: globalCrash,
      friends: friendsData, pendingRequests: getPendingRequestsFor(td.username),
      sessionToken: newToken,
      chatHistory: globalChatHistory.slice(-60),
      avatar: playerAvatars[td.username] || null,
      onlinePlayers: Object.values(sessions).map(s => s.username),
      supplyPressure
    });
    // Broadcast updated player list
    io.emit('players_online', { count: Object.keys(sessions).length, usernames: Object.values(sessions).map(s => s.username) });
    console.log('🔄 Reconnexion token:', td.username);
  });


  // ---------- CHANGER PSEUDO ----------
  socket.on('change_username', async ({ newUsername, password }) => {
    const sess = sessions[socket.id];
    if (!sess) return socket.emit('change_username_error', 'Non authentifié.');
    if (!newUsername || !password) return socket.emit('change_username_error', 'Données manquantes.');
    if (!/^[a-zA-Z0-9_\-]+$/.test(newUsername) || newUsername.length < 2 || newUsername.length > 20)
      return socket.emit('change_username_error', 'Pseudo invalide (2-20 caractères, lettres/chiffres/_/-).');
    if (newUsername === sess.username) return socket.emit('change_username_error', "C'est déjà votre pseudo.");
    try {
      const rows = await sbFetch(`players?username=eq.${encodeURIComponent(sess.username)}&select=id,password_hash`);
      if (!rows || !rows.length) return socket.emit('change_username_error', 'Compte introuvable.');
      if (rows[0].password_hash !== hashPass(password)) return socket.emit('change_username_error', 'Mot de passe incorrect.');
      const existing = await sbFetch(`players?username=eq.${encodeURIComponent(newUsername)}&select=id`);
      if (existing && existing.length) return socket.emit('change_username_error', 'Ce pseudo est déjà pris.');
      await sbFetch(`players?id=eq.${rows[0].id}`, 'PATCH', { username: newUsername });
      await sbFetch(`saves?player_id=eq.${sess.playerId}`, 'PATCH', { username: newUsername });
      const oldUsername = sess.username;
      Object.values(coopFarms).forEach(farm => {
        farm.members = farm.members.map(m => m === oldUsername ? newUsername : m);
        if (farm.leader === oldUsername) farm.leader = newUsername;
      });
      if (playerAvatars[oldUsername]) { playerAvatars[newUsername] = playerAvatars[oldUsername]; delete playerAvatars[oldUsername]; }
      if (playerColors[oldUsername])  { playerColors[newUsername]  = playerColors[oldUsername];  delete playerColors[oldUsername]; }
      sess.username = newUsername;
      Object.values(reconnectTokens).forEach(t => { if (t.username === oldUsername) t.username = newUsername; });
      socket.emit('change_username_ok', { newUsername });
      io.emit('players_online', { count: Object.keys(sessions).length, usernames: Object.values(sessions).map(s => s.username) });
      console.log('Pseudo changé : ' + oldUsername + ' -> ' + newUsername);
    } catch(e) {
      socket.emit('change_username_error', 'Erreur serveur.');
    }
  });

  // ---------- FERMES COOPERATIVES ----------
  socket.on('coop_create', async ({ farmName }) => {
    const sess = sessions[socket.id];
    if (!sess) return socket.emit('coop_error', 'Non authentifié.');
    const name = String(farmName||'').trim().slice(0,30);
    if (!name) return socket.emit('coop_error', 'Nom de ferme invalide.');
    const existing = Object.values(coopFarms).find(f => f.members.includes(sess.username));
    if (existing) return socket.emit('coop_error', 'Vous êtes déjà dans une ferme coopérative.');
    const farmId = 'coop_' + Date.now() + '_' + Math.random().toString(36).slice(2);
    const plots = [];
    for (let i = 0; i < 4; i++) plots.push({id:i, st:'empty', crop:null, planted:null, owner:null});
    coopFarms[farmId] = { id:farmId, name, leader:sess.username, members:[sess.username], invites:[], plots, harvested:{}, logs:[], createdAt:Date.now() };
    socket.emit('coop_update', coopFarms[farmId]);
    console.log('Ferme coop creee : ' + name + ' par ' + sess.username);
  });

  socket.on('coop_invite', async ({ to }) => {
    const sess = sessions[socket.id];
    if (!sess) return;
    const farm = Object.values(coopFarms).find(f => f.leader === sess.username);
    if (!farm) return socket.emit('coop_error', "Vous n'êtes pas chef d'une ferme.");
    if (farm.members.length >= 4) return socket.emit('coop_error', 'La ferme est complète (4 membres max).');
    if (farm.members.includes(to)) return socket.emit('coop_error', to + ' est déjà membre.');
    if (!await areFriends(sess.username, to)) return socket.emit('coop_error', 'Vous devez être amis pour inviter.');
    if (Object.values(coopFarms).find(f => f.members.includes(to))) return socket.emit('coop_error', to + ' est déjà dans une ferme coopérative.');
    if (farm.invites.find(inv => inv.to === to)) return socket.emit('coop_error', 'Invitation déjà envoyée.');
    farm.invites.push({ to, from: sess.username, ts: Date.now() });
    socket.emit('coop_invite_sent', { to, farmName: farm.name });
    const targetSock = getSocketByUsername(to);
    if (targetSock) io.to(targetSock.socketId).emit('coop_invite_received', { farmId: farm.id, farmName: farm.name, from: sess.username });
  });

  socket.on('coop_join', ({ farmId }) => {
    const sess = sessions[socket.id];
    if (!sess) return;
    const farm = coopFarms[farmId];
    if (!farm) return socket.emit('coop_error', 'Ferme introuvable.');
    if (farm.members.length >= 4) return socket.emit('coop_error', 'La ferme est complète.');
    const inv = farm.invites.find(i => i.to === sess.username);
    if (!inv) return socket.emit('coop_error', "Vous n'avez pas été invité.");
    if (Object.values(coopFarms).find(f => f.members.includes(sess.username))) return socket.emit('coop_error', 'Vous êtes déjà dans une ferme coopérative.');
    farm.members.push(sess.username);
    farm.invites = farm.invites.filter(i => i.to !== sess.username);
    farm.logs.unshift({ t: new Date().toLocaleTimeString('fr'), txt: sess.username + ' a rejoint la ferme !', cls:'ok' });
    farm.members.forEach(m => {
      const s = getSocketByUsername(m);
      if (s) io.to(s.socketId).emit('coop_update', farm);
    });
  });

  socket.on('coop_decline', ({ farmId }) => {
    const sess = sessions[socket.id];
    if (!sess) return;
    const farm = coopFarms[farmId];
    if (!farm) return;
    farm.invites = farm.invites.filter(i => i.to !== sess.username);
    socket.emit('coop_invite_declined', { farmId });
  });

  socket.on('coop_plant', ({ plotId, seedId }) => {
    const sess = sessions[socket.id];
    if (!sess) return;
    const farm = Object.values(coopFarms).find(f => f.members.includes(sess.username));
    if (!farm) return socket.emit('coop_error', "Vous n'êtes pas dans une ferme coopérative.");
    const plot = farm.plots.find(p => p.id === plotId);
    if (!plot || plot.st !== 'empty') return socket.emit('coop_error', 'Parcelle non disponible.');
    const seed = COOP_SEEDS.find(s => s.id === seedId);
    if (!seed) return socket.emit('coop_error', 'Graine coop invalide.');
    const state = playerStates[sess.playerId];
    if (!state) return;
    if (state.wallet < seed.pr) return socket.emit('coop_error', 'Solde insuffisant.');
    state.wallet -= seed.pr;
    state.spent = (state.spent||0) + seed.pr;
    plot.st = 'growing'; plot.crop = seedId; plot.planted = Date.now(); plot.owner = sess.username;
    farm.logs.unshift({ t: new Date().toLocaleTimeString('fr'), txt: sess.username + ' a planté ' + seed.ico + ' ' + seed.nm, cls:'inf' });
    if (farm.logs.length > 50) farm.logs.pop();
    socket.emit('state_update', { state });
    farm.members.forEach(m => {
      const s = getSocketByUsername(m);
      if (s) io.to(s.socketId).emit('coop_update', farm);
    });
  });

  socket.on('coop_harvest', ({ plotId }) => {
    const sess = sessions[socket.id];
    if (!sess) return;
    const farm = Object.values(coopFarms).find(f => f.members.includes(sess.username));
    if (!farm) return;
    const plot = farm.plots.find(p => p.id === plotId);
    if (!plot || plot.st !== 'ready') return socket.emit('coop_error', 'Parcelle non prête.');
    const seed = COOP_SEEDS.find(s => s.id === plot.crop);
    if (!seed) return;
    if (!farm.harvested[seed.id]) farm.harvested[seed.id] = { qty: 0 };
    farm.harvested[seed.id].qty++;
    plot.st = 'empty'; plot.crop = null; plot.planted = null; plot.owner = null;
    farm.logs.unshift({ t: new Date().toLocaleTimeString('fr'), txt: sess.username + ' a récolté ' + seed.ico + ' ' + seed.nm, cls:'ok' });
    if (farm.logs.length > 50) farm.logs.pop();
    farm.members.forEach(m => {
      const s = getSocketByUsername(m);
      if (s) io.to(s.socketId).emit('coop_update', farm);
    });
  });

  socket.on('coop_sell', ({ seedId }) => {
    const sess = sessions[socket.id];
    if (!sess) return;
    const farm = Object.values(coopFarms).find(f => f.members.includes(sess.username));
    if (!farm) return socket.emit('coop_error', "Vous n'êtes pas dans une ferme coopérative.");
    const inv = farm.harvested[seedId];
    if (!inv || !inv.qty) return socket.emit('coop_error', 'Rien à vendre.');
    const seed = COOP_SEEDS.find(s => s.id === seedId);
    if (!seed) return;
    const qty = inv.qty;
    const gross = seed.bv * qty;
    const fee = gross * COM;
    const net = gross - fee;
    const share = net / farm.members.length;
    delete farm.harvested[seedId];
    farm.logs.unshift({ t: new Date().toLocaleTimeString('fr'), txt: sess.username + ' a vendu ' + qty + '× ' + seed.ico + ' -> +' + net.toFixed(4) + ' USDC partagé', cls:'pos' });
    if (farm.logs.length > 50) farm.logs.pop();
    farm.members.forEach(m => {
      const memberSess = getSocketByUsername(m);
      if (!memberSess) return;
      const mState = playerStates[memberSess.playerId];
      if (!mState) return;
      mState.wallet = f4(mState.wallet + share);
      mState.earned = f4(mState.earned + share);
      mState.fees   = f4((mState.fees||0) + (fee/farm.members.length));
      logState(mState, 'Coop vente ' + seed.ico + ' ' + seed.nm + ' x' + qty + ' — part : +' + share.toFixed(4) + ' USDC', 'pos');
      logTxState(mState, 'sell', '[COOP] ' + qty + 'x ' + seed.ico + ' ' + seed.nm, share);
      io.to(memberSess.socketId).emit('state_update', { state: mState });
      io.to(memberSess.socketId).emit('coop_update', farm);
    });
  });

  socket.on('coop_leave', () => {
    const sess = sessions[socket.id];
    if (!sess) return;
    const farm = Object.values(coopFarms).find(f => f.members.includes(sess.username));
    if (!farm) return;
    if (farm.leader === sess.username && farm.members.length > 1) {
      farm.leader = farm.members.find(m => m !== sess.username);
    }
    farm.members = farm.members.filter(m => m !== sess.username);
    farm.logs.unshift({ t: new Date().toLocaleTimeString('fr'), txt: sess.username + ' a quitté la ferme.', cls:'neg' });
    if (farm.members.length === 0) {
      delete coopFarms[farm.id];
    } else {
      farm.members.forEach(m => {
        const s = getSocketByUsername(m);
        if (s) io.to(s.socketId).emit('coop_update', farm);
      });
    }
    socket.emit('coop_left');
  });

  socket.on('get_coop', () => {
    const sess = sessions[socket.id];
    if (!sess) return;
    const farm = Object.values(coopFarms).find(f => f.members.includes(sess.username));
    if (farm) socket.emit('coop_update', farm);
    else socket.emit('coop_none');
  });

  socket.on('get_coop_seeds', () => {
    socket.emit('coop_seeds', COOP_SEEDS);
  });

  // ---------- FORCE INIT DONE (correction vieux comptes) ----------
  socket.on('force_init_done', () => {
    const sess = sessions[socket.id];
    if (!sess) return;
    const state = playerStates[sess.playerId];
    if (!state) return;
    if (!state.initDone) {
      state.initDone = true;
      // S'assurer que le plot 0 n'est pas bloqué en 'init'
      if (state.plots && state.plots[0] && state.plots[0].st === 'init') {
        state.plots[0].st = 'empty';
        state.plots[0].crop = null;
        state.plots[0].planted = null;
      }
      persistPlayerState(sess.playerId, sess.username, state);
      console.log('🔧 initDone forcé pour:', sess.username);
    }
  });

  // ---------- SET NAME COLOR ----------
  socket.on('set_name_color', ({ color }) => {
    const sess = sessions[socket.id];
    if (!sess) return;
    const allowed = ['#8eff5a','#ffcc22','#5599ff','#aa44ff','#ff4444','#ff8844','#44ffdd','#ff88cc','#ffffff','#7eb87a'];
    if (!allowed.includes(color)) return;
    playerColors[sess.username] = color;
    socket.emit('name_color_ok', { color });
  });

  // ---------- CHAT GLOBAL ----------
  socket.on('chat_global', ({ text }) => {
    const sess = sessions[socket.id];
    if (!sess || !text) return;
    const clean = String(text).trim().slice(0, 200);
    if (!clean) return;
    const entry = {
      from: sess.username,
      text: clean,
      ts: Date.now(),
      avatar: playerAvatars[sess.username] || null,
      nameColor: playerColors[sess.username] || null
    };
    globalChatHistory.push(entry);
    if (globalChatHistory.length > 100) globalChatHistory.shift();
    io.emit('chat_global', entry);
  });

  socket.on('get_chat_history', () => {
    socket.emit('chat_history', globalChatHistory.slice(-60));
  });

  // ---------- CHAT PRIVÉ ----------
  socket.on('private_message', ({ to, text }) => {
    const sess = sessions[socket.id];
    if (!sess || !to || !text) return;
    const clean = String(text).trim().slice(0, 500);
    if (!clean) return;
    const entry = {
      from: sess.username, to,
      text: clean, ts: Date.now(),
      avatar: playerAvatars[sess.username] || null,
      nameColor: playerColors[sess.username] || null
    };
    const key = [sess.username, to].sort().join('|');
    if (!privateMessages[key]) privateMessages[key] = [];
    privateMessages[key].push(entry);
    if (privateMessages[key].length > 200) privateMessages[key].shift();

    // Send to sender
    socket.emit('private_message', { to, entry, incoming: false });
    // Send to recipient if online
    const toSess = getSocketByUsername(to);
    if (toSess) io.to(toSess.socketId).emit('private_message', { to: sess.username, entry, incoming: true });
  });

  socket.on('get_private_history', ({ with: other }) => {
    const sess = sessions[socket.id];
    if (!sess || !other) return;
    const key = [sess.username, other].sort().join('|');
    socket.emit('private_history', { with: other, history: privateMessages[key] || [] });
  });

  // ---------- AVATAR ----------
  socket.on('set_avatar', ({ avatar }) => {
    const sess = sessions[socket.id];
    if (!sess || !avatar) return;
    if (avatar.length > 600000) return socket.emit('game_error', 'Image trop lourde.');
    playerAvatars[sess.username] = avatar;
    socket.emit('avatar_saved');
    io.emit('avatar_update', { username: sess.username, avatar });
  });

  // Batch avatar request - send cached avatars for multiple usernames
  socket.on('get_avatars', ({ usernames }) => {
    if (!Array.isArray(usernames)) return;
    const batch = {};
    usernames.forEach(u => {
      if (playerAvatars[u]) batch[u] = playerAvatars[u];
    });
    if (Object.keys(batch).length) socket.emit('avatars_batch', batch);
  });

  // ---------- RÉCLAMER RÉCOMPENSE MISSION ----------
  socket.on('claim_mission', ({ missionId }) => {
    const sess = sessions[socket.id];
    if (!sess) return;
    const state = playerStates[sess.playerId];
    if (!state || !state.dailyMissions) return;
    const m = state.dailyMissions.find(x => x.id === missionId);
    if (!m || !m.done || m.claimed) return socket.emit('game_error', 'Mission non disponible.');
    m.claimed = true;
    state.wallet = f4(state.wallet + m.reward);
    state.earned = f4(state.earned + m.reward);
    addXP(state, m.xp || XP_REWARDS.mission, sess.username, socket.id);
    logState(state, '🎯 Récompense mission : +' + m.reward + ' USDC & +' + (m.xp||50) + ' XP', 'ok');
    logTxState(state, 'mission', '🎯 ' + m.txt, m.reward);
    socket.emit('state_update', { state });
  });

  // ---------- GET MISSIONS JOURNALIÈRES ----------
  socket.on('get_missions', () => {
    const sess = sessions[socket.id];
    if (!sess) return;
    const state = playerStates[sess.playerId];
    if (!state) return;
    generateDailyMissions(state);
    socket.emit('missions_update', state.dailyMissions);
  });

  // ---------- ENCHÈRES — CRÉER ----------
  socket.on('auction_create', ({ seedId, qty, startPrice, durationMin }) => {
    const sess = sessions[socket.id];
    if (!sess) return;
    const state = playerStates[sess.playerId];
    if (!state) return;
    const s = SEEDS.find(x => x.id === seedId);
    if (!s) return socket.emit('game_error', 'Graine introuvable.');
    const inv = state.harvested[seedId];
    if (!inv || inv.qty < qty) return socket.emit('game_error', 'Inventaire insuffisant.');
    if (qty < 1 || qty > 20) return socket.emit('game_error', 'Quantité invalide (1-20).');
    const sp = Math.max(0.001, parseFloat(startPrice) || s.bv * qty * 0.5);
    const durMs = Math.min(60, Math.max(5, parseInt(durationMin)||10)) * 60000;
    // Retirer les graines de l'inventaire
    state.harvested[seedId].qty -= qty;
    if (state.harvested[seedId].qty <= 0) delete state.harvested[seedId];
    const aId = 'auc_' + Date.now() + '_' + Math.random().toString(36).slice(2,6);
    auctions[aId] = {
      id: aId, seller: sess.username,
      seedId, seedNm: s.nm, seedIco: s.ico, qty,
      startPrice: f4(sp), currentPrice: f4(sp),
      highestBidder: null, endsAt: Date.now() + durMs,
      bids: [], status: 'open'
    };
    logState(state, '🔨 Enchère créée : ' + qty + '× ' + s.nm + ' — mise à prix ' + f4(sp) + ' USDC', 'inf');
    socket.emit('state_update', { state });
    io.emit('auction_new', auctions[aId]);
  });

  // ---------- ENCHÈRES — ENCHÉRIR ----------
  socket.on('auction_bid', ({ auctionId, amount }) => {
    const sess = sessions[socket.id];
    if (!sess) return;
    const state = playerStates[sess.playerId];
    if (!state) return;
    const a = auctions[auctionId];
    if (!a || a.status !== 'open') return socket.emit('game_error', 'Enchère introuvable ou terminée.');
    if (a.seller === sess.username) return socket.emit('game_error', 'Vous ne pouvez pas enchérir sur votre propre enchère.');
    if (Date.now() >= a.endsAt) return socket.emit('game_error', 'Enchère expirée.');
    const bid = parseFloat(amount);
    if (isNaN(bid) || bid <= a.currentPrice) return socket.emit('game_error', 'L\'enchère doit dépasser ' + f4(a.currentPrice) + ' USDC.');
    if (state.wallet < bid) return socket.emit('game_error', 'Solde insuffisant.');
    // Rembourser l'enchérisseur précédent
    if (a.highestBidder && a.highestBidder !== sess.username) {
      const prevSess = Object.values(sessions).find(s => s.username === a.highestBidder);
      if (prevSess) {
        const prevState = playerStates[prevSess.playerId];
        if (prevState) {
          prevState.wallet = f4(prevState.wallet + a.currentPrice);
          logState(prevState, '🔨 Surenchéri par ' + sess.username + ' — ' + f4(a.currentPrice) + ' USDC remboursé', 'neg');
          io.to(prevSess.socketId).emit('state_update', { state: prevState });
        }
      }
    }
    // Débiter le nouveau enchérisseur
    state.wallet = f4(state.wallet - bid);
    // Si même enchérisseur, rembourser son ancienne mise
    if (a.highestBidder === sess.username) state.wallet = f4(state.wallet + a.currentPrice);
    a.currentPrice = f4(bid);
    a.highestBidder = sess.username;
    a.bids.unshift({ bidder: sess.username, amount: f4(bid), ts: Date.now() });
    if (a.bids.length > 20) a.bids.pop();
    logState(state, '🔨 Enchère placée : ' + f4(bid) + ' USDC sur ' + a.qty + '× ' + a.seedNm, 'neg');
    socket.emit('state_update', { state });
    io.emit('auction_update', a);
  });

  // ---------- ENCHÈRES — LISTE ----------
  socket.on('get_auctions', () => {
    const list = Object.values(auctions).filter(a => a.status === 'open' || (a.status === 'ended' && Date.now() - a.endsAt < 60000));
    socket.emit('auctions_list', list);
  });

  // ---------- PRÊTS — PROPOSER ----------
  socket.on('loan_offer', async ({ to, amount, interestRate, durationHours }) => {
    const sess = sessions[socket.id];
    if (!sess) return;
    if (sess.username === to) return socket.emit('game_error', 'Vous ne pouvez pas vous prêter à vous-même.');
    const state = playerStates[sess.playerId];
    if (!state) return;
    const amt = parseFloat(amount);
    const rate = Math.min(50, Math.max(1, parseFloat(interestRate)||10)); // 1-50%
    const dur = Math.min(72, Math.max(1, parseInt(durationHours)||24)); // 1-72h
    if (isNaN(amt) || amt < 0.01) return socket.emit('game_error', 'Montant invalide (min 0.01).');
    if (state.wallet < amt) return socket.emit('game_error', 'Solde insuffisant.');
    if (!await areFriends(sess.username, to)) return socket.emit('game_error', 'Vous devez être amis pour proposer un prêt.');
    // Débiter le prêteur
    state.wallet = f4(state.wallet - amt);
    const loanId = 'loan_' + Date.now() + '_' + Math.random().toString(36).slice(2,6);
    const dueAt = Date.now() + dur * 3600000;
    const toRepay = f4(amt * (1 + rate / 100));
    // Ajouter à loansSent du prêteur
    if (!state.loansSent) state.loansSent = [];
    state.loansSent.push({ id: loanId, to, amount: amt, interestRate: rate, toRepay, dueAt, status: 'pending' });
    logState(state, '💸 Prêt proposé à ' + to + ' : ' + amt + ' USDC @ ' + rate + '% (à rembourser ' + toRepay + ')', 'neg');
    logTxState(state, 'loan_out', '💸 Prêt → ' + to, -amt);
    socket.emit('state_update', { state });
    // Notifier le destinataire
    const toSess = getSocketByUsername(to);
    if (toSess) {
      const toState = playerStates[toSess.playerId];
      if (toState) {
        if (!toState.loans) toState.loans = [];
        toState.loans.push({ id: loanId, from: sess.username, amount: amt, interestRate: rate, toRepay, dueAt, status: 'pending' });
        logState(toState, '💸 Offre de prêt reçue de ' + sess.username + ' : ' + amt + ' USDC @ ' + rate + '%', 'inf');
        io.to(toSess.socketId).emit('state_update', { state: toState });
        io.to(toSess.socketId).emit('loan_received', { id: loanId, from: sess.username, amount: amt, interestRate: rate, toRepay, dueAt });
      }
    } else {
      // Stocker pour quand il se connecte — déjà dans state.loans
      const rows = await sbFetch(`saves?username=eq.${encodeURIComponent(to)}&select=player_id,save_data`);
      if (rows && rows.length && rows[0].save_data) {
        const s2 = rows[0].save_data;
        if (!s2.loans) s2.loans = [];
        s2.loans.push({ id: loanId, from: sess.username, amount: amt, interestRate: rate, toRepay, dueAt, status: 'pending' });
        await sbFetch(`saves?player_id=eq.${encodeURIComponent(rows[0].player_id)}`, 'PATCH', { save_data: s2 });
      }
    }
  });

  // ---------- PRÊTS — ACCEPTER ----------
  socket.on('loan_accept', ({ loanId }) => {
    const sess = sessions[socket.id];
    if (!sess) return;
    const state = playerStates[sess.playerId];
    if (!state || !state.loans) return;
    const loan = state.loans.find(l => l.id === loanId && l.status === 'pending');
    if (!loan) return socket.emit('game_error', 'Prêt introuvable.');
    if (Date.now() > loan.dueAt) return socket.emit('game_error', 'Ce prêt a expiré.');
    loan.status = 'accepted';
    state.wallet = f4(state.wallet + loan.amount);
    logState(state, '💸 Prêt de ' + loan.from + ' accepté : +' + loan.amount + ' USDC (à rembourser ' + loan.toRepay + ')', 'ok');
    logTxState(state, 'loan_in', '💸 Prêt ← ' + loan.from, loan.amount);
    socket.emit('state_update', { state });
    // MAJ côté prêteur
    const lenderSess = getSocketByUsername(loan.from);
    if (lenderSess) {
      const ls = playerStates[lenderSess.playerId];
      if (ls && ls.loansSent) {
        const sl = ls.loansSent.find(l => l.id === loanId);
        if (sl) sl.status = 'accepted';
        logState(ls, '💸 Prêt accepté par ' + sess.username, 'ok');
        io.to(lenderSess.socketId).emit('state_update', { state: ls });
      }
    }
  });

  // ---------- PRÊTS — REFUSER ----------
  socket.on('loan_decline', ({ loanId }) => {
    const sess = sessions[socket.id];
    if (!sess) return;
    const state = playerStates[sess.playerId];
    if (!state || !state.loans) return;
    const loan = state.loans.find(l => l.id === loanId && l.status === 'pending');
    if (!loan) return;
    loan.status = 'declined';
    logState(state, '💸 Prêt de ' + loan.from + ' refusé.', 'neg');
    socket.emit('state_update', { state });
    // Rembourser le prêteur
    const lenderSess = getSocketByUsername(loan.from);
    if (lenderSess) {
      const ls = playerStates[lenderSess.playerId];
      if (ls) {
        ls.wallet = f4(ls.wallet + loan.amount);
        if (ls.loansSent) { const sl = ls.loansSent.find(l => l.id === loanId); if (sl) sl.status = 'declined'; }
        logState(ls, '💸 Prêt refusé par ' + sess.username + ' — ' + loan.amount + ' USDC remboursé', 'neg');
        io.to(lenderSess.socketId).emit('state_update', { state: ls });
      }
    }
  });

  // ---------- PRÊTS — REMBOURSER ----------
  socket.on('loan_repay', ({ loanId }) => {
    const sess = sessions[socket.id];
    if (!sess) return;
    const state = playerStates[sess.playerId];
    if (!state || !state.loans) return;
    const loan = state.loans.find(l => l.id === loanId && l.status === 'accepted');
    if (!loan) return socket.emit('game_error', 'Prêt introuvable ou non actif.');
    if (state.wallet < loan.toRepay) return socket.emit('game_error', 'Solde insuffisant pour rembourser (' + loan.toRepay + ' USDC).');
    state.wallet = f4(state.wallet - loan.toRepay);
    loan.status = 'repaid';
    logState(state, '💸 Prêt remboursé à ' + loan.from + ' : −' + loan.toRepay + ' USDC', 'neg');
    logTxState(state, 'loan_repay', '💸 Remboursement → ' + loan.from, -loan.toRepay);
    socket.emit('state_update', { state });
    // Créditer le prêteur
    const lenderSess = getSocketByUsername(loan.from);
    if (lenderSess) {
      const ls = playerStates[lenderSess.playerId];
      if (ls) {
        ls.wallet = f4(ls.wallet + loan.toRepay);
        ls.earned = f4(ls.earned + (loan.toRepay - loan.amount));
        if (ls.loansSent) { const sl = ls.loansSent.find(l => l.id === loanId); if (sl) sl.status = 'repaid'; }
        logState(ls, '💸 ' + sess.username + ' a remboursé son prêt : +' + loan.toRepay + ' USDC', 'ok');
        logTxState(ls, 'loan_repaid', '💸 Remboursement ← ' + sess.username, loan.toRepay);
        io.to(lenderSess.socketId).emit('state_update', { state: ls });
      }
    }
  });

  // ---------- DÉCONNEXION ----------
  socket.on('disconnect', async () => {
    const sess = sessions[socket.id];
    if (sess) {
      const state = playerStates[sess.playerId];
      if (state) await persistPlayerState(sess.playerId, sess.username, state);
      console.log('👋 Déconnexion:', sess.username);
      delete sessions[socket.id];
      // Broadcast updated online player list
      io.emit('players_online', { count: Object.keys(sessions).length, usernames: Object.values(sessions).map(s => s.username) });
    }
  });
});

// ===== HELPER: BUILD FRIENDS DATA =====
async function buildFriendsData(friendNames) {
  if (!friendNames.length) return [];
  const result = [];
  for (const name of friendNames) {
    try {
      const rows = await sbFetch(`saves?username=eq.${encodeURIComponent(name)}&select=username,wallet,plots_owned,total_earned,updated_at`);
      if (rows && rows.length) {
        const r = rows[0];
        result.push({
          username: r.username,
          wallet:   parseFloat(r.wallet || 0),
          earned:   parseFloat(r.total_earned || 0),
          plots:    r.plots_owned || 0,
          updatedAt: r.updated_at
        });
      } else {
        result.push({ username: name, wallet: 0, earned: 0, plots: 0, updatedAt: null });
      }
    } catch(e) {
      result.push({ username: name, wallet: 0, earned: 0, plots: 0, updatedAt: null });
    }
  }
  return result;
}

// ===== DÉMARRAGE =====
const PORT = process.env.PORT || 3000;
server.listen(PORT, () => console.log(`🌱 TerraCapital server running on port ${PORT}`));
