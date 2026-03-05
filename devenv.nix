{ pkgs, lib, config, inputs, ... }:

{
  languages.go.enable = true;
  languages.dotnet.enable = true;
  languages.java.enable = true;
  languages.java.maven.enable = true;
  languages.python.enable = true;
  languages.javascript.enable = true;
  languages.javascript.bun.enable = true;
  packages = [ pkgs.bashInteractive ];

  processes = {
    load-generator = {
      cwd = "./load-generator/";
      exec = "dotnet run";
    };
    processor-dotnet = {
      cwd = "./processor-dotnet/";
      exec = "dotnet run";
    };
    processor-java = {
      cwd = "./processor-java/";
      exec = "mvn compile exec:java";
    };
    estimator-dotnet = {
      cwd = "./estimator/";
      exec = "go run ./cmd/estimator --lease-container leases-dotnet --processor-name sample-processor-dotnet";
    };
    estimator-java = {
      cwd = "./estimator/";
      exec = "go run ./cmd/estimator --lease-container leases-java --processor-name sample-processor-java";
    };
  };
}
