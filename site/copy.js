// Adds a copy button to every command. The page works without it.
for (const pre of document.querySelectorAll("pre")) {
  if (pre.closest(".answer")) continue;
  const box = document.createElement("div");
  box.className = "copy";
  pre.replaceWith(box);
  const button = document.createElement("button");
  button.type = "button";
  button.textContent = "Copy";
  button.addEventListener("click", async () => {
    try {
      await navigator.clipboard.writeText(pre.textContent.trim());
      button.textContent = "Copied";
    } catch {
      button.textContent = "Select it";
    }
    setTimeout(() => (button.textContent = "Copy"), 1500);
  });
  box.append(pre, button);
}
