require "digest/sha256"

# TLS configurations with the certificates of spec/fixtures, and with short-lived
# ones, which have to be new.
module Fixtures
  DIRECTORY = File.expand_path("#{__DIR__}/../fixtures")

  # Issued by the CA. "server" is for localhost, server.example, 127.0.0.1 and
  # ::1, and "other" for other.example and *.wild.example.
  def self.server_context(name = "server", key = name) : OpenSSL::SSL::Context::Server
    context("#{DIRECTORY}/#{name}.crt", "#{DIRECTORY}/#{key}.key")
  end

  private def self.context(certificate, key) : OpenSSL::SSL::Context::Server
    context = OpenSSL::SSL::Context::Server.new
    context.certificate_chain = certificate
    context.private_key = key
    context
  end

  # Trusts the CA.
  def self.client_context : OpenSSL::SSL::Context::Client
    context = OpenSSL::SSL::Context::Client.new
    context.ca_certificates = "#{DIRECTORY}/ca.crt"
    context
  end

  # The certificate with this name, in DER.
  def self.der(name : String) : Bytes
    openssl({"x509", "-in", "#{DIRECTORY}/#{name}.crt", "-outform", "DER"})
  end

  # A new certificate that nobody issued, for another name than that of the host, and
  # its hash.
  def self.self_signed : {OpenSSL::SSL::Context::Server, Bytes}
    path = File.tempname("web-transport")
    openssl({"req", "-x509", "-nodes", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-days", "10",
             "-subj", "/CN=pinned.example", "-keyout", "#{path}.key", "-out", "#{path}.crt"})
    der = openssl({"x509", "-in", "#{path}.crt", "-outform", "DER"})
    {context("#{path}.crt", "#{path}.key"), Digest::SHA256.digest(der)}
  ensure
    {".key", ".crt"}.each { |extension| File.delete?("#{path}#{extension}") } if path
  end

  private def self.openssl(arguments) : Bytes
    output, error = IO::Memory.new, IO::Memory.new
    status = Process.run("openssl", arguments, output: output, error: error)
    raise "openssl #{arguments.first} failed: #{error}" unless status.success?
    output.to_slice
  end
end
