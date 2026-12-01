# MQTT sink honors proxy settings {#mqtt-sink-proxy}

## Summary

The `mqtt` sink now honors the standard `proxy` settings (component, global, and the
`HTTP_PROXY`/`HTTPS_PROXY`/`NO_PROXY` environment variables) and tunnels the broker connection
through an HTTP `CONNECT` proxy. The `https` proxy is used when `tls` is enabled, the `http` proxy
otherwise. Both `http://` and `https://` proxy endpoints are supported, optionally with basic-auth
credentials in the URL, and behave like the `http` sink: an `https://` proxy is verified against
the sink's `tls.ca_file` when set (the system roots otherwise). MQTT sinks running where these environment variables are set now connect
through that proxy.

## Migration

To keep connecting to the broker directly, disable the proxy on the sink, or add the broker host
to `no_proxy`:

#### Old

```yaml
sinks:
  mqtt:
    type: mqtt
    host: mqtt.example.com
```

#### New

```yaml
sinks:
  mqtt:
    type: mqtt
    host: mqtt.example.com
    proxy:
      enabled: false
```

authors: frankhorv
