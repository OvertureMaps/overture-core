// Accessibility check over one page of each type. Every page shares one theme, so
// a sample keeps the check fast. Build the site first, then serve `site/` on
// port 8000.
const pages = [
  "", // home
  "overture_spark/", // package home
  "reference/overture_spark/job/", // API reference
];

module.exports = {
  defaults: {
    standard: "WCAG2AA",
    // H32: Material's search box filters as you type and has no submit button.
    ignore: ["WCAG2AA.Principle3.Guideline3_2.3_2_2.H32.2"],
    chromeLaunchConfig: { args: ["--no-sandbox"] },
  },
  urls: pages
    .map((page) => `http://127.0.0.1:8000/${page}`)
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
