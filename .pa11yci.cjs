// Accessibility check over every page of the built site. Build it first, then
// serve `site/` on port 8000. 404.html is skipped: its asset URLs are absolute
// to the production base path.
const { readdirSync } = require("node:fs");
const path = require("node:path");

const site = path.join(__dirname, "site");

module.exports = {
  defaults: {
    standard: "WCAG2AA",
    // H32: Material's search box filters as you type and has no submit button.
    ignore: ["WCAG2AA.Principle3.Guideline3_2.3_2_2.H32.2"],
    chromeLaunchConfig: { args: ["--no-sandbox"] },
  },
  urls: readdirSync(site, { recursive: true })
    .map((file) => file.split(path.sep).join("/"))
    .filter((file) => file === "index.html" || file.endsWith("/index.html"))
    .sort()
    .map((file) => `http://127.0.0.1:8000/${file.slice(0, -"index.html".length)}`)
    // Each page is checked in the light scheme, then again in the dark one.
    // Reloading after the toggle restores the saved scheme with no color
    // transition; headless Chrome can measure contrast partway through one.
    // The query string only keeps the two results apart.
    .flatMap((url) => [
      url,
      {
        url: `${url}?scheme=dark`,
        actions: [
          "click element label[for=__palette_1]",
          `navigate to ${url}?scheme=dark`,
          "wait for element body[data-md-color-scheme=slate] to be visible",
        ],
      },
    ]),
};
