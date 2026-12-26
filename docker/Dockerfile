# The image has the binaries of the release and compiles nothing. scripts/image-context.sh makes
# the directory for the build. The base has the certificates, a user without rights (65532), and
# no shell. Its glibc must not be older than the one of the machine that builds the binaries.
FROM gcr.io/distroless/cc-debian13:nonroot@sha256:147226966a55b5d45e282d5c504872f2b0abcc2ef2a3a7eba44f8e175f872bdd

ARG TARGETARCH
COPY licences/ /usr/share/doc/taktlog/
# A new volume gets the owner of this directory.
COPY --chown=65532:65532 data/ /var/lib/taktlog/
COPY ${TARGETARCH}/taktlog /usr/local/bin/taktlog

ENV TAKTLOG_LOG_DIR=/var/lib/taktlog/log \
    TAKTLOG_HTTP_LISTEN=0.0.0.0:8181 \
    TAKTLOG_NODE_LISTEN=0.0.0.0:8182
VOLUME /var/lib/taktlog
EXPOSE 8181 8182
ENTRYPOINT ["/usr/local/bin/taktlog"]
CMD ["serve"]
