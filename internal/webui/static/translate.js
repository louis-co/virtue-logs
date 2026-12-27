import { $, app, esc, icon, action, endpoint, modal, copy } from "./ui.js";

const examples = {
  logql: '{service=~".+"} |= "GET"',
  sql: "SELECT service, count(*) AS hits\nFROM logs WHERE level = 'error'\nGROUP BY service ORDER BY hits DESC LIMIT 10",
};

export function openTranslator(apply) {
  const dlg = modal(
    "Translate to LogsQL",
    `<div class="translation-source">
 <label>Source language<select id="translation-language"><option value="logql">LogQL</option><option value="sql">SQL</option></select></label>
 <button class="btn" id="translation-example">Use example</button>
 </div>
 <label>Original query<textarea id="translation-input" class="mono" rows="4" spellcheck="false" autocapitalize="off" autocomplete="off" maxlength="32768"></textarea></label>
 <div id="translation-feedback" aria-live="polite" hidden></div>
 <section id="translation-result" hidden><div class="translation-source"><strong>LogsQL preview</strong><button class="btn" id="translation-copy">${icon("copy", 14)} Copy</button></div><pre class="mono" id="translation-query"></pre></section>
 <p class="muted">Previewing sends the text to this server for conversion. Running replaces your query and filters in ${app.sample ? "the sample workspace" : "tenant " + esc(app.tenant)} and keeps the current time range.</p>`,
    action("syntax", "Back") +
      `<button class="btn primary" id="translation-preview" disabled>Translate</button><button class="btn primary" id="translation-run" hidden>${icon("play", 14)} Run in explorer</button>`,
    "wide",
  );
  const source = $("#translation-language", dlg),
    input = $("#translation-input", dlg),
    preview = $("#translation-preview", dlg),
    run = $("#translation-run", dlg),
    result = $("#translation-result", dlg),
    output = $("#translation-query", dlg),
    feedback = $("#translation-feedback", dlg),
    drafts = new Map();
  let language = source.value,
    pending;
  function reset() {
    pending?.abort();
    pending = null;
    feedback.hidden = result.hidden = run.hidden = true;
    output.textContent = feedback.textContent = "";
    preview.hidden = false;
    preview.textContent = "Translate";
    preview.disabled = !input.value.trim();
    input.placeholder = examples[language];
  }
  input.addEventListener("input", reset);
  source.onchange = () => {
    drafts.set(language, input.value);
    language = source.value;
    input.value = drafts.get(language) || "";
    reset();
    input.focus();
  };
  $("#translation-example", dlg).onclick = () => {
    input.value = examples[language];
    reset();
    input.focus();
  };
  $("#translation-copy", dlg).onclick = () => copy(output.textContent);
  preview.onclick = async () => {
    reset();
    const request = (pending = new AbortController());
    preview.disabled = true;
    preview.textContent = "Translating…";
    try {
      const response = await fetch(endpoint("api/query/translate"), {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        signal: request.signal,
        body: JSON.stringify({ language, input: input.value }),
      });
      if (!response.ok) throw Error((await response.text()).trim() || "Translation failed");
      const { query, warnings } = await response.json();
      if (!current()) return;
      output.textContent = query;
      result.hidden = run.hidden = false;
      preview.hidden = true;
      if (warnings?.length) {
        feedback.className = "translation-warning";
        feedback.textContent = warnings.join("\n");
        feedback.hidden = false;
      }
      run.focus({ preventScroll: true });
    } catch (err) {
      if (!current()) return;
      feedback.className = "translation-error";
      feedback.textContent = err.message;
      feedback.hidden = false;
    } finally {
      if (current()) {
        pending = null;
        preview.textContent = "Translate";
        preview.disabled = false;
        (feedback.hidden ? result : feedback).scrollIntoView({ block: "nearest" });
      }
    }
    function current() {
      return pending === request && dlg.open && input.isConnected;
    }
  };
  run.onclick = () => {
    if (!run.hidden && output.textContent) apply(output.textContent);
  };
  dlg.addEventListener("close", () => pending?.abort(), { once: true });
  reset();
  input.focus({ preventScroll: true });
}
