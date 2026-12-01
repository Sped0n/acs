{
  config,
  lib,
  acsPackage,
  ...
}:
let
  secret = "/run/secrets/forgejo-cache";
  maxGiB = config.services.my-runner.cacheMaxSizeInGib;
in
{
  systemd.services.acs = {
    wantedBy = [ "multi-user.target" ];
    serviceConfig = {
      DynamicUser = true;
      CacheDirectory = "acs";
      CacheDirectoryMode = "0700";
      LoadCredential = "cache-secret:${secret}";
      ExecStart = "${lib.getExe acsPackage} -dir /var/cache/acs -max-gib ${toString maxGiB} -secret-file %d/cache-secret";
      Restart = "on-failure";
    };
  };

  services.forgejo-runner.instances.default = {
    settings.cache.external_server = "http://127.0.0.1:8085";
    secrets.cache.secret_url = secret;
  };
  systemd.services.forgejo-runner-default = {
    wants = [ "acs.service" ];
    after = [ "acs.service" ];
  };
  systemd.timers.runner-cache-purge.enable = false;
}
