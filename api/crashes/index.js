// ARAAP — live read from the Fabric SQL analytics endpoint via a service principal.
// Returns a compact, encoded per-crash dataset the dashboard filters client-side.
const sql = require('mssql');
const { ClientSecretCredential } = require('@azure/identity');

let cache = { at: 0, body: null };            // 10-minute in-memory cache
const TTL = 10 * 60 * 1000;

module.exports = async function (context, req) {
  try {
    if (cache.body && Date.now() - cache.at < TTL) {
      return done(context, cache.body);
    }

    // 1) get an Entra token for the SQL endpoint, as the service principal
    const cred = new ClientSecretCredential(
      process.env.TENANT_ID, process.env.CLIENT_ID, process.env.CLIENT_SECRET
    );
    const token = (await cred.getToken('https://database.windows.net/.default')).token;

    // 2) connect to the Fabric SQL analytics endpoint
    const pool = await new sql.ConnectionPool({
      server: process.env.SQL_SERVER,          // oq6cq4...datawarehouse.fabric.microsoft.com
      port: 1433,
      database: process.env.SQL_DB,            // your lakehouse name, e.g. Raw_crash_data
      options: { encrypt: true, trustServerCertificate: false, enableArithAbort: true },
      authentication: { type: 'azure-active-directory-access-token', options: { token } },
      connectionTimeout: 30000,
      requestTimeout: 180000,
      pool: { max: 2, min: 0, idleTimeoutMillis: 30000 }
    }).connect();

    // 3) one query: slim per-crash row with dimension values
    const q = `
      SELECT d.[year] AS y, s.severity_desc AS sev, loc.LGA_NAME AS lga,
             loc.latitude AS lat, loc.longitude AS lon, t.[hour] AS h,
             lt.light_condition_desc AS light, su.SURFACE_COND_DESC AS surf,
             loc.ROAD_TYPE AS road, DATEPART(weekday, d.full_date) AS wd
      FROM gold.fact_accident f
      LEFT JOIN gold.dim_date d  ON f.date_key = d.date_key
      LEFT JOIN gold.dim_time t  ON f.time_key = t.time_key
      LEFT JOIN gold.dim_severity s ON f.severity_key = s.severity_key
      LEFT JOIN gold.dim_location loc ON f.location_key = loc.location_key
      LEFT JOIN gold.dim_light_condition lt ON f.light_condition_key = lt.light_condition_key
      LEFT JOIN gold.dim_surface_condition su ON f.surface_cond_key = su.surface_cond_key`;
    const rs = await pool.request().query(q);
    await pool.close();

    // 4) build dictionaries + encode to small ints (keeps the payload light)
    const lists = { sev: [], light: [], surf: [], road: [] };
    const idx = (k, v) => { v = (v == null ? 'Unknown' : String(v)); const L = lists[k]; let i = L.indexOf(v); if (i < 0) { i = L.length; L.push(v); } return i; };
    const lgaMap = new Map(); const lgas = [];
    const records = [];
    for (const r of rs.recordset) {
      const name = r.lga || 'Unknown';
      if (!lgaMap.has(name)) { lgaMap.set(name, lgas.length); lgas.push([name, r.lat ?? null, r.lon ?? null]); }
      records.push([ r.y | 0, idx('sev', r.sev), lgaMap.get(name), (r.h == null ? -1 : r.h | 0),
                     idx('light', r.light), idx('surf', r.surf), idx('road', r.road), (r.wd | 0) ]);
    }

    const body = JSON.stringify({
      total: records.length,
      years: [...new Set(records.map(x => x[0]))].filter(Boolean).sort(),
      sev: lists.sev, light: lists.light, surf: lists.surf, road: lists.road,
      lgas, records
    });
    cache = { at: Date.now(), body };
    return done(context, body);

  } catch (e) {
    context.res = { status: 500, headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ error: e.message }) };
  }
};

function done(context, body) {
  context.res = { headers: { 'Content-Type': 'application/json', 'Cache-Control': 'public, max-age=300' }, body };
}
