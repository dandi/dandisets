#!/bin/bash
#
# See https://github.com/dandi/dandi-archive/issues/2998
#
set -eu

cd "$(mktemp -d ${TMPDIR:-/tmp}/nwb-XXXXXXX)"

for dandiset_ver in "$@"; do
    echo "I: $dandiset_ver"
    dandiset=${dandiset_ver%/*} 
    ver=${dandiset_ver#*/} 
    [ "$dandiset" != "$ver" ] || ver=draft
    curl -s https://dandiarchive.s3.amazonaws.com/dandisets/$dandiset/$ver/dandiset.jsonld | jq . >  $dandiset-$ver-manifest.jsonld
    curl -s https://api.dandiarchive.org/api/dandisets/$dandiset/versions/$ver/ | jq . > $dandiset-$ver-metadata.json
    diff -Naur $dandiset-$ver-metadata.json $dandiset-$ver-manifest.jsonld || :
done
