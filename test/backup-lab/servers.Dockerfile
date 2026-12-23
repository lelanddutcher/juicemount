# The SFTP and WebDAV servers of the backup lab: OpenSSH and Apache mod_dav.
FROM alpine:3.22
RUN apk add --no-cache openssh-server openssh-sftp-server openssh-keygen \
      apache2 apache2-webdav apache2-ssl apache2-utils openssl
COPY servers.sh /servers.sh
ENTRYPOINT ["/bin/sh", "/servers.sh"]
