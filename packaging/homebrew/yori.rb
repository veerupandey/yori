class Yori < Formula
  desc "Lean, single-binary Rust personal assistant runtime powered by Kageha"
  homepage "https://github.com/veerupandey/yori"
  url "https://github.com/veerupandey/yori.git", branch: "main"
  version "0.1.0"
  license "MIT"

  depends_on "node" => :build
  depends_on "rust" => :build

  def install
    system "npm", "--prefix", "web", "ci", "--no-audit", "--no-fund"
    system "npm", "--prefix", "web", "run", "build"
    system "cargo", "install", *std_cargo_args
  end

  service do
    run [opt_bin/"yori", "serve"]
    keep_alive true
    log_path var/"log/yori.log"
    error_log_path var/"log/yori.err.log"
  end

  test do
    assert_match "yori", shell_output("#{bin}/yori version")
  end
end
