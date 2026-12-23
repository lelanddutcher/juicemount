# The farm as server/juicefarm/Dockerfile runs it, without whisper and its
# 1.5 GB model: the same runtime, JuiceFS, ffmpeg and entrypoint. The lab runs
# only the derivatives mode. Context: the lab's work folder with bin/jmfarm.
FROM juicedata/mount:ce-v1.3.1@sha256:ddba2917edee5af0e0dc367c79aae55f91de4666f8c13795d238b937d44e3b3c AS juicefs
FROM debian:trixie-slim
RUN apt-get update -q && apt-get install -y -q --no-install-recommends ffmpeg ca-certificates fuse3 libgomp1 util-linux librados2 libgfapi0 python3 \
    && rm -rf /var/lib/apt/lists/* && mkdir -p /models && touch /models/ggml-medium.en.bin \
    && ffmpeg -v error -f lavfi -i testsrc=s=64x64:r=5:d=1 -f lavfi -i sine=d=1 -c:v libx264 -pix_fmt yuv420p -c:a aac /base.mp4 \
    && ffmpeg -v error -f lavfi -i smptebars=s=64x64:r=5:d=1 -f lavfi -i sine=f=90:d=1,volume=0.2 -c:v libx264 -pix_fmt yuv420p -c:a aac /other.mp4
COPY --from=juicefs /usr/local/bin/juicefs /usr/local/bin/juicefs
COPY --from=juicefs /usr/lib/libfdb_c.s[o] /usr/lib/
COPY jmfarm /usr/local/bin/jmfarm
COPY entrypoint.sh /entrypoint.sh
ENTRYPOINT ["/bin/sh", "/entrypoint.sh"]
