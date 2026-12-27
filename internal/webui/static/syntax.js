// This scanner understands the same comments, quoting and mixed-endpoint
// intervals as internal/ql. Validation still belongs to the server.
const space = /\s/u;
const word = /[\p{L}\p{N}_.$-]/u;
const quote = (ch) => ch === '"' || ch === "'" || ch === "`";
export const quoteField = (field) =>
  /^[a-zA-Z_][a-zA-Z0-9_.-]*$/.test(field) ? field : JSON.stringify(field);
export function* scan(input) {
  let depth = 0;
  for (let i = 0; i < input.length; ) {
    const start = i,
      c = input[i++];
    let kind = "op";
    if (space.test(c)) {
      while (i < input.length && space.test(input[i])) i++;
      kind = "space";
    } else if (c === "#") {
      while (i < input.length && input[i] !== "\n") i++;
      kind = "comment";
    } else if (quote(c)) {
      kind = "unfinished";
      while (i < input.length) {
        const x = input[i++];
        if (x === "\\" && c !== "`" && i < input.length) i++;
        else if (x === c) {
          kind = "literal";
          break;
        }
      }
    } else if (word.test(c)) {
      while (i < input.length && word.test(input[i])) i++;
      kind = "word";
    } else if ("([{".includes(c)) kind = "open";
    else if (")]}".includes(c)) {
      depth = Math.max(0, depth - 1);
      kind = "close";
    } else if (c === "|") kind = "pipe";
    yield { start, end: i, text: input.slice(start, i), kind, depth };
    if (kind === "open") depth++;
  }
}
const significant = (t) => t.kind !== "space" && t.kind !== "comment";
export function splitQuery(input) {
  const tokens = [...scan(input)].filter(significant);
  const pipes = tokens.filter((t) => t.kind === "pipe" && t.depth === 0);
  return { tokens, pipes };
}
export function filtered(input, filters) {
  if (!filters.length) return input;
  // Strip comments only for the composed request. Leaving a comment at
  // the end of a selector could comment out the closing ')' or a filter.
  const cleaned = Array.from(scan(input), (t) => (t.kind === "comment" ? " " : t.text))
    .join("")
    .trim()
    .replace(/;$/, "")
    .trimEnd();
  const { tokens, pipes } = splitQuery(cleaned);
  const boundary = pipes[0]?.start ?? cleaned.length;
  const endOptions =
    tokens[0]?.text.toLowerCase() === "options" && tokens[1]?.text === "("
      ? tokens.find((t) => t.kind === "close" && t.depth === 0 && t.start < boundary)?.end || 0
      : 0;
  const selector = cleaned.slice(endOptions, boundary).trim();
  return [
    cleaned.slice(0, endOptions),
    selector && selector !== "*" ? "(" + selector + ")" : "",
    ...filters.map((x) => x.expression),
    cleaned.slice(boundary),
  ]
    .filter(Boolean)
    .join(" ");
}
export function formatQuery(input) {
  // Move outer stages to their own line without rewriting strings, stream
  // selectors, nested pipelines or comments, including commented-out pipes.
  const { pipes } = splitQuery(input);
  if (!pipes.length) return input.trim();
  const lines = [input.slice(0, pipes[0].start).trim()];
  for (let i = 0; i < pipes.length; i++) {
    const stage = input.slice(pipes[i].end, pipes[i + 1]?.start).trim();
    lines.push(stage ? "| " + stage : "|");
  }
  return lines.join("\n");
}
const statsFunctions = new Set(
  "any avg count count_empty count_uniq count_uniq_hash field_max field_min histogram json_values max median min quantile rate rate_sum row_any row_max row_min stddev sum sum_len uniq_values values".split(
    " ",
  ),
);
export function hasStats(input) {
  const { tokens } = splitQuery(input);
  return tokens.some((t, i) => {
    if (t.kind !== "pipe" || t.depth !== 0 || !tokens[i + 1]) return false;
    const name = tokens[i + 1].text.toLowerCase();
    return (
      name === "stats" || ((name === "by" || statsFunctions.has(name)) && tokens[i + 2]?.text === "(")
    );
  });
}
export function addStage(query, stage) {
  const tokens = [...scan(query)].filter(significant);
  const last = tokens.at(-1);
  if (!last) return "* | " + stage;
  // A trailing line comment must end before adding the new pipe.
  return query.slice(0, last.text === ";" ? last.start : last.end).trimEnd() + " | " + stage;
}

const keywords = new Set(
  "and or not by as in if asc desc limit offset first last before after from at with default prefix result_prefix".split(
    " ",
  ),
);
export function paint(input, esc) {
  const tokens = [...scan(input)];
  let body = "",
    prev;
  for (let i = 0; i < tokens.length; i++) {
    const t = tokens[i];
    const next = tokens[i + 1]?.kind === "space" ? tokens[i + 2] : tokens[i + 1];
    let type;
    if (t.kind === "comment") type = "comment";
    else if (t.kind === "space") type = "";
    else if (t.kind === "pipe" || prev?.kind === "pipe") type = "pipe";
    else if (next?.text === ":" && (t.kind === "word" || t.kind === "literal")) type = "field";
    else if (t.kind === "literal" || t.kind === "unfinished") type = "literal";
    else if (t.kind === "word") {
      if (/^-?\d/.test(t.text)) type = "number";
      else if (next?.text === "(" || keywords.has(t.text.toLowerCase())) type = "keyword";
    }
    body += type ? `<span class="syntax-${type}">${esc(t.text)}</span>` : esc(t.text);
    if (significant(t)) prev = t;
  }
  return body;
}
function stages(fields) {
  const label = quoteField(
    ["service", "service.name", "app", "level", "job", "host"].find((x) => fields.includes(x)) ||
      fields.find((x) => !x.startsWith("_")) ||
      "_stream",
  );
  return [
    "stats count() as events",
    `stats by (${label}) count() as events`,
    `top 10 (${label})`,
    "sort by (_time desc)",
    "fields _time, _msg",
    "filter ",
    "limit 100",
    "unpack_json",
    "unpack_logfmt",
    "unpack_syslog",
    "unpack_words",
    "stream_context before 3 after 3",
    `uniq by (${label}) with hits`,
    `first 1 by (_time) partition by (${label})`,
    `last 1 by (_time) partition by (${label})`,
    "stats by (_time:1m) count() as events",
    "stats rate() as events_per_second",
    "running_stats count() as n",
    "total_stats count() as total",
    "drop_empty_fields",
    "collapse_nums",
    "query_stats",
    "field_names",
    "field_values " + label,
    "block_stats",
    "blocks_count",
    "facets",
    "offset 100",
    "sample 10",
    "extract ",
    "extract_regexp ",
    "replace ",
    "replace_regexp ",
    "format ",
    "rename ",
    "delete ",
    "copy ",
    "coalesce(",
    "split ",
    "unroll ",
    "math ",
    "len(_msg) as bytes",
    "hash(_msg) as fingerprint",
    "set_stream_fields " + label,
    "time_add ",
    "join ",
    "union ",
    "pack_json",
    "pack_logfmt",
  ];
}
function decodeField(text) {
  if (text.startsWith('"')) {
    try {
      return JSON.parse(text);
    } catch {
      return "";
    }
  }
  return quote(text[0]) ? text.slice(1, -1) : text;
}
// Return replacement offsets rather than attempting to find the word again
// once a user has clicked. Offsets are textarea-compatible UTF-16 indices.
export function completions(input, pos, fields, values, rows, force = false) {
  if (input.length > 65536) return;
  const before = input.slice(0, pos);
  const all = [...scan(before)];
  if (all.at(-1)?.kind === "comment") return;
  const tokens = all.filter(significant);
  let start = pos,
    end = pos,
    tail = "";
  const last = tokens.at(-1);
  const partial = last?.end === pos && ["word", "unfinished"].includes(last.kind);
  if (partial) {
    start = last.start;
    tail = tokens.pop().text;
    if (last.kind === "word") while (end < input.length && word.test(input[end])) end++;
    else {
      const current = scan(input.slice(start)).next().value;
      if (current.kind === "literal") end = start + current.text.length;
    }
  }
  const lower = tail.toLowerCase();
  const choices = [];
  const add = (kind, name, insert, prefix = lower) => {
    if (choices.length < 10 && name.toLowerCase().startsWith(prefix) && (force || insert !== tail))
      choices.push({ kind, name, insert });
  };
  const prev = tokens.at(-1)?.text;
  const exact = prev === "=" && tokens.at(-2)?.text === ":";
  if (prev === ":" || exact) {
    const field = decodeField(tokens.at(exact ? -3 : -2)?.text || "");
    if (!field || (last?.kind === "literal" && !partial)) return;
    const prefix = quote(tail[0]) ? lower.slice(1) : lower;
    const seen = new Set();
    const suggestValue = (value) => {
      if (value == null || seen.has(value)) return;
      seen.add(value);
      const text = String(value);
      if (text.length > 256 || (!force && text.toLowerCase() === prefix && tail)) return;
      const quoted = JSON.stringify(text);
      add("Value", text || '""', (exact ? "" : "=") + quoted, prefix);
    };
    if (field === "_time" && !exact) {
      for (const duration of ["5m", "15m", "1h", "6h", "1d", "7d"]) add("Interval", duration, duration);
    } else {
      for (const v of values.get(field) || []) suggestValue(v.value);
      for (const row of rows.slice(0, 100)) if (Object.hasOwn(row, field)) suggestValue(row[field]);
    }
  } else if (last?.kind === "unfinished") return;
  else if (prev === "|") {
    for (const stage of stages(fields)) add("Pipe", stage, stage);
  } else if (
    tokens.at(-1)?.text.toLowerCase() === "stats" ||
    (prev === "," && tokens.some((t) => t.text === "stats" && t.depth === 0) && tokens.at(-1).depth === 0)
  ) {
    for (const name of statsFunctions)
      add("Function", name + "(", name === "count" ? "count()" : name + "(");
  } else if (force || tail || ["(", ",", "{"].includes(prev)) {
    const pipeIndex = tokens.map((t) => t.text).lastIndexOf("|");
    const pipe = tokens[pipeIndex + 1]?.text.toLowerCase();
    const bare =
      prev === "{" ||
      prev === "," ||
      prev === "(" ||
      (pipeIndex >= 0 && !["filter", "where"].includes(pipe));
    for (const field of new Set([...fields, "_time", "_msg", "_stream", "_stream_id"])) {
      if (choices.length === 10) break;
      const insert = quoteField(field);
      add("Field", field, insert + (bare || input[end] === ":" ? "" : ":"));
    }
  }
  if (choices.length) return { start, end, choices };
}
