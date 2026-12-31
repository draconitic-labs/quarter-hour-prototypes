fn main() {
    // Builds the frontend (`npm run build` writes ../frontend/dist) into the binary, for the page's scheme.
    wisp_webview::scheme::embed("../frontend/dist", "ui_files");
}
