# bw-nifi
Repository für die Erstellung und Pflege von Custom Prozessoren

# build
uv run -- pip install -r requirements.txt -t extensions/NAR-INF/bundled-dependencies
cd extensions
zip -r ../dist/bw.nar ./*
