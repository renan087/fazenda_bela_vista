"""Rotas públicas canônicas e aliases web do SiSFarm."""

PUBLIC_PAGES = ("/", "/cadastro", "/termos", "/privacidade")
CRAWLER_FILES = ("/robots.txt", "/sitemap.xml", "/favicon.ico")
RENDER_HOST = "fazenda-bela-vista-web.onrender.com"
PUBLIC_HOST_ALIASES = frozenset({
    "sisfarm.com.br", "www.sisfarm.com.br",
})
