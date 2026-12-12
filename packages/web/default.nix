# The landing page, apart from the binary: a change to the page must not
# change the store path of the services, or a deploy restarts them all.
{ pkgs, ... }:
pkgs.runCommandLocal "octoflow-web"
  {
    src = pkgs.lib.fileset.toSource {
      root = ../../web;
      fileset = ../../web;
    };
    nativeBuildInputs = [ pkgs.openssl ];
  }
  ''
    cp -r $src $out
    chmod u+w $out
    # The page has one script, in the page itself. The policy names it by
    # its hash, so a script that someone gets into the page does not run.
    # The hash is of the text between the tags, with its first line end.
    test "$(grep -c '<script' $out/index.html)" = 1
    hash=$({ printf '\n'; awk '/^<script>$/{f=1;next} /^<\/script>$/{f=0} f' $out/index.html; } \
      | openssl dgst -sha256 -binary | openssl base64)
    # nginx includes this file where it serves the page
    cat > $out/headers.conf <<CONF
    add_header Content-Security-Policy "default-src 'none'; script-src 'sha256-$hash'; style-src 'unsafe-inline'; connect-src 'self' http: https:; base-uri 'none'; form-action 'none'; frame-ancestors 'none'" always;
    add_header X-Content-Type-Options nosniff always;
    add_header Referrer-Policy no-referrer always;
    CONF
  ''
