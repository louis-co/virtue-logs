try {
  document.documentElement.dataset.theme =
    localStorage.getItem("open-vlogs.theme") === "dark" ? "dark" : "light";
} catch {
  document.documentElement.dataset.theme = "light";
}
