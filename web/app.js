const term = new Terminal({ cursorBlink: true });
let fitAddon = null;
if (typeof FitAddon !== "undefined") {
  fitAddon = new FitAddon.FitAddon();
  term.loadAddon(fitAddon);
}

const terminalElement = document.getElementById("terminal");
term.open(terminalElement);
if (fitAddon) {
  fitAddon.fit();
}
term.focus();

const scheme = location.protocol === "https:" ? "wss:" : "ws:";
const socket = new WebSocket(`${scheme}//${location.host}/ws`);
socket.binaryType = "arraybuffer";

function sendResize() {
  if (fitAddon) {
    fitAddon.fit();
  }
  const payload = JSON.stringify({
    type: "resize",
    cols: term.cols,
    rows: term.rows,
  });
  socket.send(payload);
}

socket.addEventListener("open", () => {
  sendResize();
});

socket.addEventListener("message", (event) => {
  if (typeof event.data === "string") {
    term.write(event.data);
  } else {
    term.write(new TextDecoder().decode(event.data));
  }
});

socket.addEventListener("close", () => {
  term.write("\r\n[connection closed]");
});

term.onData((data) => {
  const payload = JSON.stringify({ type: "input", data });
  socket.send(payload);
});

window.addEventListener("resize", () => {
  sendResize();
});
