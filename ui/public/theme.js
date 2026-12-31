// Runs before the first paint, so that a chosen theme does not flash. A file of its own because the
// content security policy blocks inline scripts.
try {
  const theme = localStorage.getItem("ps.theme");
  if (theme === "light" || theme === "dark") {
    document.querySelector('meta[name="color-scheme"]').content = theme;
  }
} catch {
  // storage is blocked: follow the system
}
