/** Tailwind só do catálogo público — gera CSS estático (sem Play CDN). */
module.exports = {
  content: [
    "./produtos/templates/produtos/catalogo/**/*.html",
    "./produtos/static/produtos/js/catalogo_delivery.js",
  ],
  theme: {
    extend: {},
  },
  plugins: [],
  safelist: [
    "hidden",
    "flex",
    "is-on",
    "bg-primary",
    "text-primary",
    "border-primary",
    "ring-primary",
    "bg-emerald-50",
    "border-emerald-600",
    "bg-slate-50",
    "bg-slate-200",
    "text-slate-500",
    "opacity-70",
    "catalogo-modal",
  ],
};
