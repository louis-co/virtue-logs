import { $, app, esc, icon } from "./ui.js";
import { completions, formatQuery, paint } from "./syntax.js";

// Keep a native textarea for IME, dictation, keyboard selection and wrapping.
// The mirror is presentational. It never receives focus or pointer events.
export function bindEditor(query, fieldList) {
  const menu = $("#suggestions");
  const mirror = $("#query-colors");
  let list,
    index,
    composing = false,
    previous;
  function syncScroll() {
    mirror.scrollTop = query.scrollTop;
    mirror.scrollLeft = query.scrollLeft;
  }
  function resize() {
    if (!query.clientWidth) return;
    const y = query.scrollTop;
    query.style.height = "32px";
    query.style.height = Math.min(146, Math.max(32, query.scrollHeight)) + "px";
    query.scrollTop = y;
    const styled = !composing && query.value.length > 0 && query.value.length <= 65536;
    query.classList.toggle("painted", styled);
    mirror.hidden = !styled;
    if (!styled) return;
    mirror.style.width = query.clientWidth + "px";
    if (previous !== query.value) {
      previous = query.value;
      mirror.innerHTML = paint(previous, esc) + (previous.endsWith("\n") ? "\u200b" : "");
    }
    syncScroll();
  }
  function dismiss() {
    menu.hidden = true;
    menu.replaceChildren();
    query.removeAttribute("aria-activedescendant");
    list = undefined;
  }
  function select(next) {
    const options = menu.querySelectorAll('[role="option"]');
    index = (next + options.length) % options.length;
    options.forEach((item, i) => {
      item.classList.toggle("chosen", i === index);
      item.setAttribute("aria-selected", i === index ? "true" : "false");
    });
    query.setAttribute("aria-activedescendant", options[index].id);
    const selected = options[index];
    if (selected.offsetTop < menu.scrollTop) menu.scrollTop = selected.offsetTop;
    if (selected.offsetTop + selected.offsetHeight > menu.scrollTop + menu.clientHeight)
      menu.scrollTop = selected.offsetTop + selected.offsetHeight - menu.clientHeight;
  }
  function suggest(force = false) {
    dismiss();
    if (
      app.provisionalTenant ||
      composing ||
      document.activeElement !== query ||
      query.selectionStart !== query.selectionEnd
    )
      return;
    list = completions(query.value, query.selectionStart, fieldList(), app.values, app.rows, force);
    if (!list) return;
    menu.innerHTML = list.choices
      .map(
        ({ kind, name }, i) =>
          `<button type="button" role="option" tabindex="-1" class="menu-item" data-choice="${i}" id="completion-${i}">${icon({ Field: "braces", Pipe: "square-terminal", Value: "tags", Function: "chart-line", Interval: "clock-3" }[kind], 14)}<span class="truncate">${esc(name)}</span><small>${kind}</small></button>`,
      )
      .join("");
    const room = innerHeight - query.closest(".composer").getBoundingClientRect().bottom - 14;
    menu.style.maxHeight = Math.max(88, Math.min(330, room)) + "px";
    menu.hidden = false;
    menu.scrollTop = 0;
    select(0);
  }
  function accept(i) {
    if (!list?.choices[i]) return;
    const { start, end, choices } = list;
    const { insert, kind } = choices[i];
    query.setRangeText(insert, start, end, "end");
    query.focus();
    dismiss();
    resize();
    if (kind === "Field" && insert.endsWith(":")) suggest();
  }
  function format() {
    dismiss();
    const output = formatQuery(query.value);
    if (output !== query.value) {
      query.setRangeText(output, 0, query.value.length, "end");
      query.scrollTop = 0;
    }
    query.focus();
    resize();
  }
  function toggleComment() {
    const a = query.selectionStart,
      b = query.selectionEnd;
    const start = a ? query.value.lastIndexOf("\n", a - 1) + 1 : 0;
    const upto = b > a && query.value[b - 1] === "\n" ? b - 1 : b;
    let end = query.value.indexOf("\n", upto);
    if (end < 0) end = query.value.length;
    const lines = query.value.slice(start, end).split("\n");
    const remove = lines.every((l) => l.trimStart().startsWith("#"));
    query.setRangeText(
      lines.map((l) => (remove ? l.replace(/^(\s*)# ?/, "$1") : "# " + l)).join("\n"),
      start,
      end,
      "select",
    );
    dismiss();
    resize();
  }
  function key(e) {
    if (composing || e.isComposing) return;
    const command = e.ctrlKey || e.metaKey;
    if (command && (e.key === "/" || e.code === "Slash")) toggleComment();
    else if (command && e.code === "Space") suggest(true);
    else if (e.altKey && e.shiftKey && e.code === "KeyF") format();
    else if (list && ["ArrowDown", "ArrowUp"].includes(e.key))
      select(index + (e.key === "ArrowDown" ? 1 : -1));
    else if (list && !e.shiftKey && !command && ["Enter", "Tab"].includes(e.key)) accept(index);
    else if (list && e.key === "Escape") dismiss();
    else {
      if (
        ["ArrowLeft", "ArrowRight", "Home", "End", "Tab", "PageDown", "PageUp", "Enter"].includes(e.key)
      )
        dismiss();
      return;
    }
    e.preventDefault();
    e.stopPropagation();
  }
  menu.addEventListener("mousedown", (e) => e.preventDefault());
  menu.addEventListener("click", (e) => {
    const choice = e.target.closest("[data-choice]");
    if (choice) accept(+choice.dataset.choice);
  });
  query.addEventListener("input", () => {
    resize();
    suggest();
  });
  query.addEventListener("scroll", syncScroll);
  query.addEventListener("keydown", key);
  query.addEventListener("pointerdown", dismiss);
  query.addEventListener("blur", () =>
    requestAnimationFrame(() => {
      if (document.activeElement !== query && !menu.contains(document.activeElement)) dismiss();
    }),
  );
  query.addEventListener("compositionstart", () => {
    composing = true;
    dismiss();
    resize();
  });
  query.addEventListener("compositionend", () => {
    composing = false;
    resize();
  });
  let width = 0;
  new ResizeObserver(() => {
    if (query.clientWidth !== width) {
      width = query.clientWidth;
      requestAnimationFrame(resize);
    }
  }).observe(query.parentElement);
  document.fonts?.ready.then(resize);
  return { dismiss, format, resize };
}
