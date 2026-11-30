---
"llama-agents-appserver": minor
"llama-agents-control-plane": minor
---
Rebuild the appserver and control plane images on the current lock and Debian security updates, so they ship patched filelock 4.2.7, pygments 2.20.0, dulwich 1.2.20, pyjwt 2.15.1 and python-multipart 0.0.32, plus Debian's current glibc, openssl, expat, sed, pcre2 and python3.13. Both packages now require Python 3.11 or newer (from the security relock in #886), so this is a minor release rather than a patch.
