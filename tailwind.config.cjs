/** @type {import('tailwindcss').Config} */
module.exports = {
    content: ["./templates/**/*.html", "./static/src/**/*.js"],
    theme: {
        extend: {
            fontFamily: {
                sans: ["Barlow", "system-ui", "sans-serif"],
                mono: ["Space Mono", "monospace"],
            },
        },
    },
    plugins: [],
};
