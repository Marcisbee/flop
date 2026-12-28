#!/bin/sh
# Assemble standalone pages for go:embed without a JS build tool or network.
set -eu
cd "$(dirname "$0")/shared/admin"
for page in admin login setup; do
  awk '
    /^@include / {
      file=$2
      while ((status = getline line < file) > 0) print line
      close(file)
      if (status < 0) exit 1
      next
    }
    /^@font$/ {
      printf "@font-face{font-family:Inter;src:url(data:font/woff2;base64,"
      if (system("base64 < vendor/inter.woff2 | tr -d \"\\n\"") != 0) exit 1
      print ") format(\"woff2\");font-weight:100 900;font-display:swap}"
      next
    }
    {print}
  ' "$page.html" > "../../internal/server/$page.html"
done
