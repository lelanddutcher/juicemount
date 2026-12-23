#!/bin/sh
# servers.sh certs|sftp|webdav. Logins come from the environment.
set -eu
case "$1" in
certs) # a throwaway CA and one server certificate in /certs
	cd /certs
	openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj '/CN=backup lab CA' -keyout ca.key -out ca.crt 2>/dev/null
	openssl req -newkey rsa:2048 -nodes -subj '/CN=offsite' -keyout private.key -out srv.csr 2>/dev/null
	printf 'subjectAltName=DNS:s3.lab.test,DNS:dav.lab.test\n' > ext
	openssl x509 -req -in srv.csr -CA ca.crt -CAkey ca.key -CAcreateserial -days 2 -extfile ext -out public.crt 2>/dev/null
	rm -f ca.key srv.csr ext
	chmod 644 ./*
	;;
sftp)
	adduser -D "$LAB_USER"
	printf '%s:%s\n' "$LAB_USER" "$LAB_PASSWORD" | chpasswd 2>/dev/null
	mkdir -p "/home/$LAB_USER/.ssh"
	printf '%s\n' "$LAB_PUBKEY" > "/home/$LAB_USER/.ssh/authorized_keys"
	chown -R "$LAB_USER" "/home/$LAB_USER/.ssh"
	chmod 700 "/home/$LAB_USER/.ssh"
	ssh-keygen -A >/dev/null
	exec /usr/sbin/sshd -D -e -p 2222 -o PasswordAuthentication=yes -o MaxStartups=100 -o Subsystem='sftp internal-sftp'
	;;
webdav)
	mkdir -p /dav/files /run/apache2
	printf '%s\n' "$LAB_PASSWORD" | htpasswd -i -c /run/apache2/users "$LAB_USER" 2>/dev/null
	chown -R apache:apache /dav /run/apache2
	cat > /etc/apache2/conf.d/lab.conf <<-'C'
		ServerName dav.lab.test
		LoadModule dav_module modules/mod_dav.so
		LoadModule dav_fs_module modules/mod_dav_fs.so
		DavLockDB /run/apache2/davlock
		DavLockDBType sdbm
		<VirtualHost _default_:8443>
			DocumentRoot /dav
			SSLEngine on
			SSLCertificateFile /certs/public.crt
			SSLCertificateKeyFile /certs/private.key
			<Directory /dav>
				Dav On
				AuthType Basic
				AuthName lab
				AuthUserFile /run/apache2/users
				Require valid-user
			</Directory>
		</VirtualHost>
	C
	sed -i '/^<VirtualHost/,/^<\/VirtualHost>/d; s/^Listen 443/Listen 8443/' /etc/apache2/conf.d/ssl.conf
	mv /etc/apache2/conf.d/dav.conf /tmp/ 2>/dev/null || true
	exec httpd -D FOREGROUND -e warn
	;;
esac
