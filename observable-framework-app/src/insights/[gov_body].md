---
toc: false
---

```js
import {fmtInt, fmtPct, fmtShortDate, fmtSigned, formatName, getUrlParam, isWin, pageHref, plain, record, setUrlParams, shortSeason} from "../components/format.js";
import {badge, emptyState, kpi, nameLink, opponentCell, resultPill} from "../components/ui.js";
```

```js
const gb = observable.params.gov_body;
const govBodies = await FileAttachment("../data/gov_bodies.json").json();
const gbInfo = govBodies.find((d) => d.suffix === gb) ?? {label: gb.toUpperCase(), fullName: ""};
const seasonMeta = plain(await FileAttachment(`../data/gb/${observable.params.gov_body}/season_meta.parquet`).parquet());
const sosAll = plain(await FileAttachment(`../data/gb/${observable.params.gov_body}/sos.parquet`).parquet());
const dblAll = plain(await FileAttachment(`../data/gb/${observable.params.gov_body}/double_brackets.parquet`).parquet());
const mismatchAll = plain(await FileAttachment(`../data/gb/${observable.params.gov_body}/mismatches.parquet`).parquet());
const collisionAll = plain(await FileAttachment(`../data/gb/${observable.params.gov_body}/collisions.parquet`).parquet());
const ALL_SEASONS = "All seasons";
const seasonOptions = [ALL_SEASONS, ...seasonMeta.map((d) => d.season)];
const urlSeason = getUrlParam("season");
const defaultSeason = urlSeason && seasonOptions.includes(urlSeason) ? urlSeason : (seasonMeta[0]?.season ?? ALL_SEASONS);
const seasonInput = Inputs.select(seasonOptions, {
  label: "Season",
  value: defaultSeason,
  format: (s) => (s === ALL_SEASONS ? s : shortSeason(s))
});
const season = Generators.input(seasonInput);
```

```js
setUrlParams({season: season === seasonMeta[0]?.season ? null : season});
const allSeasons = season === ALL_SEASONS;
const signed = (v) => html`<span class="delta ${v > 0 ? "up" : v < 0 ? "down" : "flat"}">${fmtSigned(v)}</span>`;

function aggregateSos(rows) {
  const grouped = d3.groups(rows, (d) => d.name).map(([name, v]) => {
    const latest = d3.greatest(v, (d) => d.season);
    const totalM = d3.sum(v, (d) => d.matches) || 1;
    const avgPre = d3.sum(v, (d) => (d.avg_pre ?? 0) * d.matches) / totalM;
    const oppAvg = d3.sum(v, (d) => (d.opp_avg_elo ?? 0) * d.matches) / totalM;
    const avgGap = d3.sum(v, (d) => (d.avg_gap ?? 0) * d.matches) / totalM;
    const pct200 = d3.sum(v, (d) => (d.pct_200plus ?? 0) * d.matches) / totalM;
    return {
      name,
      team: latest.team,
      w_key: latest.w_key,
      age_group: latest.age_group,
      matches: d3.sum(v, (d) => d.matches),
      wins: d3.sum(v, (d) => d.wins),
      losses: d3.sum(v, (d) => d.losses),
      end_elo: latest.end_elo,
      avg_pre: Math.round(avgPre * 10) / 10,
      opp_avg_elo: Math.round(oppAvg * 10) / 10,
      avg_gap: Math.round(avgGap * 10) / 10,
      pct_200plus: Math.round(pct200 * 10) / 10
    };
  });
  const sortedOpp = [...grouped].sort((a, b) => a.opp_avg_elo - b.opp_avg_elo);
  const denom = Math.max(1, sortedOpp.length - 1);
  sortedOpp.forEach((d, i) => { d.sos_pct = Math.round((1000 * i) / denom) / 10; });
  return grouped;
}

const sos = allSeasons ? aggregateSos(sosAll) : sosAll.filter((d) => d.season === season);
const dbl = allSeasons ? dblAll : dblAll.filter((d) => d.season === season);
const mismatches = allSeasons ? mismatchAll : mismatchAll.filter((d) => d.season === season);
const collisions = allSeasons ? collisionAll : collisionAll.filter((d) => d.season === season);

const p90Elo = sos.length ? d3.quantile(sos.map((d) => d.end_elo).sort(d3.ascending), 0.9) : null;
const medOpp = sos.length ? d3.median(sos, (d) => d.opp_avg_elo) : null;
const softElites = p90Elo != null && medOpp != null ? sos.filter((d) => d.end_elo >= p90Elo && d.opp_avg_elo < medOpp) : [];
const dblWrestlers = new Set(dbl.map((d) => d.name)).size;
const mismatchWrestlers = new Set(mismatches.map((d) => d.name)).size;
const collisionWrestlers = new Set(collisions.map((d) => d.name)).size;
const scopeLabel = allSeasons ? "All seasons" : shortSeason(season);
```

<div class="hero">
  <img class="hero-logo" src="../assets/logo.png" alt="">
  <div class="hero-body">
    <h1>${gbInfo.label} Schedule &amp; Data Insights</h1>
    <h2>${gbInfo.fullName} · ${scopeLabel}</h2>
    <p>Strength of schedule vs. rating, double-bracketing across age groups, high-Elo lower-tier entries, and possible merged-name collisions.</p>
  </div>
  <div class="hero-side">${seasonInput}</div>
</div>

<div class="grid grid-cols-4">
  ${kpi("Soft-schedule elites", fmtInt(softElites.length), p90Elo != null && medOpp != null ? `Elo ≥ ${fmtInt(p90Elo)}, opp. < ${fmtInt(medOpp)}` : "no qualified wrestlers", {tone: "navy"})}
  ${kpi("Double-bracket days", fmtInt(dbl.length), `${fmtInt(dblWrestlers)} wrestler${dblWrestlers === 1 ? "" : "s"}`, {tone: "accent"})}
  ${kpi("Lower-tier high-Elo", fmtInt(mismatches.length), `${fmtInt(mismatchWrestlers)} wrestler${mismatchWrestlers === 1 ? "" : "s"} (pre ≥ 1200)`, {tone: "navy"})}
  ${kpi("Suspected collisions", fmtInt(collisions.length), `${fmtInt(collisionWrestlers)} name${collisionWrestlers === 1 ? "" : "s"} flagged`, {tone: "accent"})}
</div>

<div class="section-title"><h2>Schedule strength vs. rating</h2><span>Wrestlers with 5+ matches against rated opponents · color = avg. Elo advantage (own − opp.)</span></div>

<div class="card">

```js
if (sos.length) {
  const [minX, maxX] = d3.extent(sos, (d) => d.end_elo);
  const [minY, maxY] = d3.extent(sos, (d) => d.opp_avg_elo);
  const lo = Math.max(minX, minY);
  const hi = Math.min(maxX, maxY);
  const diag = lo < hi ? [{x: lo, y: lo}, {x: hi, y: hi}] : [];
  display(resize((width) => Plot.plot({
    width,
    height: 400,
    grid: true,
    x: {label: "Current / season-end Elo", nice: true},
    y: {label: "Average opponent Elo", nice: true},
    color: {scheme: "BuRd", pivot: 0, label: "Avg. Elo gap (own − opp.)", legend: true},
    marks: [
      diag.length ? Plot.line(diag, {x: "x", y: "y", stroke: "var(--theme-foreground-faint)", strokeDasharray: "2,4", strokeWidth: 1}) : null,
      medOpp != null ? Plot.ruleY([medOpp], {stroke: "var(--theme-foreground-muted)", strokeDasharray: "4,4", strokeWidth: 1}) : null,
      p90Elo != null ? Plot.ruleX([p90Elo], {stroke: "var(--brand-gold)", strokeDasharray: "4,4", strokeWidth: 1}) : null,
      Plot.dot(sos, {x: "end_elo", y: "opp_avg_elo", fill: "avg_gap", r: 3.5, fillOpacity: 0.72, stroke: "var(--theme-background)", strokeWidth: 0.4}),
      Plot.tip(sos, Plot.pointer({
        x: "end_elo",
        y: "opp_avg_elo",
        title: (d) => `${formatName(d.name)}${d.team ? ` (${d.team})` : ""}${d.age_group ? ` · ${d.age_group}` : ""}\nElo ${fmtInt(d.end_elo)} · Opp. avg ${fmtInt(d.opp_avg_elo)} (SOS P${Math.round(d.sos_pct)})\nAvg. gap ${fmtSigned(d.avg_gap)} · ${record(d.wins, d.losses)}`
      }))
    ]
  })));
} else {
  display(emptyState("Not enough rated matches", "Need wrestlers with at least 5 matches against rated opponents."));
}
```

```js
const sosMode = view(Inputs.radio(["Largest Elo advantage", "Toughest schedules", "Soft-schedule elites"], {value: "Largest Elo advantage"}));
```

```js
let sosRows = [];
if (sosMode === "Largest Elo advantage") {
  sosRows = [...sos].sort((a, b) => (b.avg_gap ?? -Infinity) - (a.avg_gap ?? -Infinity)).slice(0, 100);
} else if (sosMode === "Toughest schedules") {
  sosRows = [...sos].sort((a, b) => (b.opp_avg_elo ?? -Infinity) - (a.opp_avg_elo ?? -Infinity)).slice(0, 100);
} else {
  sosRows = [...softElites].sort((a, b) => (a.opp_avg_elo ?? Infinity) - (b.opp_avg_elo ?? Infinity));
}
display(
  sosRows.length
    ? Inputs.table(sosRows, {
        columns: ["name", "end_elo", "opp_avg_elo", "avg_gap", "sos_pct", "wins", "team"],
        header: {name: "Wrestler", end_elo: "Elo", opp_avg_elo: "Opp. Elo", avg_gap: "Avg. Δ", sos_pct: "SOS %", wins: "W–L", team: "Team"},
        format: {
          name: (v) => nameLink(gb, v),
          end_elo: fmtInt,
          opp_avg_elo: fmtInt,
          avg_gap: signed,
          sos_pct: (v) => (v != null ? `P${Math.round(v)}` : "–"),
          wins: (v, i, data) => record(v, data[i].losses)
        },
        align: {end_elo: "right", opp_avg_elo: "right", avg_gap: "right", sos_pct: "right", wins: "right"},
        layout: "auto",
        select: false,
        rows: 15.5
      })
    : emptyState("No wrestlers match this filter", "Try switching to All seasons or another view.")
);
```

</div>

<div class="section-title"><h2>Double-bracketing (adjacent age groups, same day)</h2><span>Same wrestler competing in two adjacent age divisions on the same day without collision flags</span></div>

```js
if (!dbl.length) {
  display(emptyState("No double-bracket days found", "No same-day adjacent age-group entries were detected for this scope."));
} else {
  const loM = d3.sum(dbl, (d) => d.lo_matches);
  const loW = d3.sum(dbl, (d) => d.lo_wins);
  const hiM = d3.sum(dbl, (d) => d.hi_matches);
  const hiW = d3.sum(dbl, (d) => d.hi_wins);
  const loOpp = loM ? d3.sum(dbl, (d) => (d.lo_opp_elo ?? 0) * d.lo_matches) / d3.sum(dbl, (d) => (d.lo_opp_elo != null ? d.lo_matches : 0)) : null;
  const hiOpp = hiM ? d3.sum(dbl, (d) => (d.hi_opp_elo ?? 0) * d.hi_matches) / d3.sum(dbl, (d) => (d.hi_opp_elo != null ? d.hi_matches : 0)) : null;
  const comp = [
    {bracket: "Lower age group", win_pct: loM ? (100 * loW) / loM : 0, matches: loM, opp_elo: loOpp ?? 0},
    {bracket: "Higher age group", win_pct: hiM ? (100 * hiW) / hiM : 0, matches: hiM, opp_elo: hiOpp ?? 0}
  ];
  display(html`<div class="grid grid-cols-2">
    <div class="card">
      <h2>Win % by age bracket</h2>
      <h3>Lower vs. higher age group on the same day</h3>
      ${resize((width) => Plot.plot({
        width,
        height: 220,
        x: {label: null},
        y: {label: "Win %", domain: [0, 100], grid: true},
        color: {domain: ["Lower age group", "Higher age group"], range: ["var(--win)", "var(--brand-gold)"]},
        marks: [
          Plot.barY(comp, {x: "bracket", y: "win_pct", fill: "bracket", rx: 4}),
          Plot.text(comp, {x: "bracket", y: "win_pct", dy: -8, fontWeight: 700, text: (d) => `${fmtPct(d.win_pct, 1)} (${d.matches} matches)`}),
          Plot.ruleY([0])
        ]
      }))}
    </div>
    <div class="card">
      <h2>Avg. opponent Elo by bracket</h2>
      <h3>Similar opponent Elo with lower win % in older bracket signals age-pool Elo isolation</h3>
      ${resize((width) => Plot.plot({
        width,
        height: 220,
        x: {label: null},
        y: {label: "Avg. opp. Elo", grid: true, nice: true},
        color: {domain: ["Lower age group", "Higher age group"], range: ["var(--accent-line)", "var(--brand-gold)"]},
        marks: [
          Plot.barY(comp, {x: "bracket", y: "opp_elo", fill: "bracket", rx: 4}),
          Plot.text(comp, {x: "bracket", y: "opp_elo", dy: -8, fontWeight: 700, text: (d) => fmtInt(d.opp_elo)}),
          Plot.ruleY([0])
        ]
      }))}
    </div>
  </div>`);
}
```

<div class="card">

```js
const dblMode = view(Inputs.radio(["By wrestler", "By event day"], {value: "By wrestler"}));
```

```js
if (!dbl.length) {
  display(emptyState("No rows to display"));
} else if (dblMode === "By wrestler") {
  const byW = d3.groups(dbl, (d) => d.name).map(([name, v]) => ({
    name,
    team: v[0].team,
    days: v.length,
    ages: [...new Set(v.flatMap((d) => (d.ages ? d.ages.split(", ") : [])))].sort().join(", "),
    lo_w: d3.sum(v, (d) => d.lo_wins),
    lo_m: d3.sum(v, (d) => d.lo_matches),
    hi_w: d3.sum(v, (d) => d.hi_wins),
    hi_m: d3.sum(v, (d) => d.hi_matches),
    avg_gap: d3.mean(v, (d) => d.avg_gap),
    last: v[0].date
  })).sort((a, b) => b.days - a.days || (b.avg_gap ?? -Infinity) - (a.avg_gap ?? -Infinity));
  display(Inputs.table(byW, {
    columns: ["name", "days", "ages", "lo_w", "hi_w", "avg_gap", "last", "team"],
    header: {name: "Wrestler", days: "Days", ages: "Ages", lo_w: "Lower W–L", hi_w: "Higher W–L", avg_gap: "Avg. Δ", last: "Last", team: "Team"},
    format: {
      name: (v) => nameLink(gb, v),
      lo_w: (v, i, data) => record(v, data[i].lo_m - v),
      hi_w: (v, i, data) => record(v, data[i].hi_m - v),
      avg_gap: signed,
      last: fmtShortDate
    },
    align: {days: "right", lo_w: "right", hi_w: "right", avg_gap: "right"},
    layout: "auto",
    select: false,
    rows: 15.5
  }));
} else {
  display(Inputs.table(dbl, {
    columns: ["date", "name", "ages", "lo_wins", "hi_wins", "lo_opp_elo", "hi_opp_elo", "weights", "tournaments"],
    header: {date: "Date", name: "Wrestler", ages: "Ages", lo_wins: "Lower W–L", hi_wins: "Higher W–L", lo_opp_elo: "Lo Opp.", hi_opp_elo: "Hi Opp.", weights: "Weights", tournaments: "Events"},
    format: {
      date: fmtShortDate,
      name: (v) => nameLink(gb, v),
      lo_wins: (v, i, data) => record(v, data[i].lo_matches - v),
      hi_wins: (v, i, data) => record(v, data[i].hi_matches - v),
      lo_opp_elo: fmtInt,
      hi_opp_elo: fmtInt
    },
    align: {lo_wins: "right", hi_wins: "right", lo_opp_elo: "right", hi_opp_elo: "right"},
    layout: "auto",
    select: false,
    rows: 15.5
  }));
}
```

</div>

<div class="section-title"><h2>High-Elo entries in lower divisions</h2><span>Matches with pre-match Elo ≥ 1200 in Novice, Bronze, Rookie, Beginner, or JV brackets</span></div>

<div class="card">

```js
const resultCell = (v) => resultPill(isWin(v));
display(
  mismatches.length
    ? Inputs.table(mismatches, {
        columns: ["date", "name", "tier", "pre", "opp_elo", "gap", "result", "opp", "weight", "tournament"],
        header: {date: "Date", name: "Wrestler", tier: "Tier", pre: "Pre Elo", opp_elo: "Opp. Elo", gap: "Gap", result: "Res.", opp: "Opponent", weight: "Weight", tournament: "Tournament"},
        format: {
          date: fmtShortDate,
          name: (v) => nameLink(gb, v),
          tier: (v) => badge(v),
          pre: fmtInt,
          opp_elo: fmtInt,
          gap: signed,
          result: resultCell,
          opp: (v, i, data) => opponentCell(gb, data[i].name, v)
        },
        align: {pre: "right", opp_elo: "right", gap: "right", result: "center"},
        layout: "auto",
        select: false,
        rows: 15.5
      })
    : emptyState("No lower-tier high-Elo entries", "No matches with pre-match Elo ≥ 1200 were found in Novice/Bronze/Rookie/JV brackets.")
);
```

</div>

<div class="section-title"><h2>Possible name collisions (data quality)</h2><span>Same name appearing on the same day with different teams, a ≥15 lb jump, or non-adjacent age groups</span></div>

<div class="card">

```js
display(
  collisions.length
    ? Inputs.table(collisions, {
        columns: ["date", "name", "reason", "teams", "weights", "matches", "tournaments"],
        header: {date: "Date", name: "Name", reason: "Flag", teams: "Teams", weights: "Weights", matches: "Bouts", tournaments: "Events"},
        format: {
          date: fmtShortDate,
          name: (v) => nameLink(gb, v),
          reason: (v) => badge(v, "warn")
        },
        align: {matches: "right"},
        layout: "auto",
        select: false,
        rows: 15.5
      })
    : emptyState("No collisions flagged", "No same-day multi-team, ≥15 lb jump, or non-adjacent age anomalies were found.")
);
```

</div>

<details class="method">
<summary>How to interpret these patterns</summary>

- **Top-of-pool ceiling effect:** Because Elo ratings are open-ended and brackets pair wrestlers primarily by weight (not rating), the highest-rated wrestlers naturally face opponents near the league average, producing large positive `Avg. Elo gap` values even without entering weaker divisions.
- **Age-group Elo isolation:** Youth wrestlers mostly compete within their own age bracket, so Elo calibrates *within* each age group rather than across ages. When a strong younger wrestler moves up an age group (double-bracketing), they can still appear to be a heavy Elo favorite against older peers whose pool has more newcomers starting at `850`.
- **NVWF scramble pairings:** Regular-season NVWF meets use weight-based scramble brackets without fixed age-group labels in the weight column, so age sessions (`Ban/Mid`, `Juniors`, `Int/Srs`) are inferred from the tournament name and scramble ranges are excluded from weight-jump flags.
- **Name collisions:** Wrestlers are keyed by `(governing body, name)`. When two different athletes share a name, their histories can merge—producing same-day appearances on different teams, large weight jumps (≥15 lb), or non-adjacent age divisions. Truncated team-name variants and `Unattached`/`None` entries are filtered out to reduce false positives.

</details>
