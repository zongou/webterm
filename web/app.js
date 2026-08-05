window.onload = (() => {
    const term = new Terminal({
        cursorStyle: "block",
        cursorBlink: true,
        fontSize: 14,
        theme: { background: "#000000" },
    });

    term.options.allowProposedApi = true;
    const fitAddon = new FitAddon.FitAddon();
    const uincode11Addon = new Unicode11Addon.Unicode11Addon();
    const webglAddon = new WebglAddon.WebglAddon();
    const imageAddon = new ImageAddon.ImageAddon({
        enableSizeReports: true, // whether to enable CSI t reports (see below)
        pixelLimit: 16777216, // max. pixel size of a single image
        sixelSupport: true, // enable sixel support
        sixelScrolling: true, // whether to scroll on image output
        sixelPaletteLimit: 256, // initial sixel palette size
        sixelSizeLimit: 25000000, // size limit of a single sixel sequence
        storageLimit: 128, // FIFO storage limit in MB
        showPlaceholder: true, // whether to show a placeholder for evicted images
        iipSupport: true, // enable iTerm IIP support
        iipSizeLimit: 20000000, // size limit of a single IIP sequence
    });

    const scheme = location.protocol === "https:" ? "wss:" : "ws:";
    const socket = new WebSocket(`${scheme}//${location.host}/ws`);
    socket.binaryType = "arraybuffer";

    function sendResize() {
        fitAddon.fit();
        const payload = JSON.stringify({
            type: "resize",
            cols: term.cols,
            rows: term.rows,
        });
        socket.send(payload);
    }

    socket.addEventListener("open", () => {
        const terminalElement = document.getElementById("terminal");
        term.open(terminalElement);
        term.focus();
        term.loadAddon(fitAddon);
        term.loadAddon(uincode11Addon);
        term.loadAddon(webglAddon);
        term.loadAddon(new WebLinksAddon.WebLinksAddon());
        term.loadAddon(imageAddon);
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

    window.visualViewport.addEventListener("resize", () => {
        sendResize();
    });
})