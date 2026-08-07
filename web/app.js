window.onload = (() => {
    const defaults = {
        fontSize: 14,
        fontFamily: "monospace",
        theme: { background: "#000000" },
        cursorBlink: true,
        cursorStyle: "block",
        fullscreen: false,
        enableSixel: false,
    };

    const term = new Terminal({
        cursorStyle: defaults.cursorStyle,
        cursorBlink: defaults.cursorBlink,
        fontSize: defaults.fontSize,
        fontFamily: defaults.fontFamily,
        theme: defaults.theme,
    });

    let imageAddon = null;
    let imageAddonLoaded = false;

    term.options.allowProposedApi = true;
    const fitAddon = new FitAddon.FitAddon();
    const uincode11Addon = new Unicode11Addon.Unicode11Addon();
    const webglAddon = new WebglAddon.WebglAddon();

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

    function applyConfig(config) {
        for (const [key, value] of Object.entries(config)) {
            if (term.options.hasOwnProperty(key)) {
                if (term.options[key] !== value) {
                    console.log(`update term ${key} ${term.options[key]} => ${value}`)
                    term.options[key] = value
                }
            }
        }


        const nextConfig = { ...defaults, ...config };

        // term.options.fontSize = nextConfig.fontSize;
        // term.options.fontFamily = nextConfig.fontFamily;
        // term.options.cursorBlink = nextConfig.cursorBlink;
        // term.options.cursorStyle = nextConfig.cursorStyle;
        // term.options.theme = nextConfig.theme;
        // term.options.scrollback = nextConfig.scrollback;
        sendResize();


        if (nextConfig.fullscreen) {
            if (document.fullscreenElement === null) {
                document.documentElement.requestFullscreen().catch(() => { });
            }
        } else if (document.fullscreenElement !== null) {
            document.exitFullscreen().catch(() => { });
        }

        if (nextConfig.enableSixel) {
            if (!imageAddonLoaded) {
                imageAddon = new ImageAddon.ImageAddon({
                    enableSizeReports: true,
                    pixelLimit: 16777216,
                    sixelSupport: true,
                    sixelScrolling: true,
                    sixelPaletteLimit: 256,
                    sixelSizeLimit: 25000000,
                    storageLimit: 128,
                    showPlaceholder: true,
                    iipSupport: true,
                    iipSizeLimit: 20000000,
                });
                term.loadAddon(imageAddon);
                imageAddonLoaded = true;
            }
        } else if (imageAddonLoaded && imageAddon) {
            try {
                imageAddon.dispose();
            } catch (error) {
                console.warn("failed to unload image addon", error);
            }
            imageAddon = null;
            imageAddonLoaded = false;
        }
    }

    socket.addEventListener("open", () => {
        const terminalElement = document.getElementById("terminal");
        term.open(terminalElement);
        term.focus();
        term.loadAddon(fitAddon);
        term.loadAddon(uincode11Addon);
        term.loadAddon(webglAddon);
        term.loadAddon(new WebLinksAddon.WebLinksAddon());
        applyConfig(defaults);
        sendResize();
    });

    socket.addEventListener("message", (event) => {
        if (typeof event.data === "string") {
            try {
                const parsed = JSON.parse(event.data);
                if (parsed && parsed.type === "config") {
                    applyConfig(JSON.parse(parsed.config));
                    return;
                }
            } catch (error) {
                // fall through and write raw terminal output
                console.log("failed to parse json");
                console.log(event.data);
            }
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