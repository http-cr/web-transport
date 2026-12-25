require "./spec_helper"

# Compiles all examples of the documentation, and checks what they claim.
private module Documentation
  ROOT = Path[__DIR__].parent

  # The code blocks of a Markdown file.
  def self.blocks(markdown : String, language = "crystal") : Array(String)
    markdown.scan(/^```#{language}\n(.*?)^```$/m).map(&.[1])
  end

  # The code blocks in the documentation comments of a source file.
  def self.comment_blocks(source : String) : Array(String)
    comments = source.lines.map { |line| line.lstrip.starts_with?('#') ? line.lstrip.lchop('#').lchop(' ') : "" }
    blocks(comments.join('\n'), language: "")
  end

  # Runs a program in the directory with the certificates.
  def self.run(program : String) : {Bool, String}
    file = File.tempfile("example", ".cr", &.puts(program))
    output = IO::Memory.new
    library_path = {ROOT / "src", ROOT / "lib", `crystal env CRYSTAL_PATH`.chomp}.join(Process::PATH_DELIMITER)
    status = Process.run("crystal", ["run", "--no-color", file.path], output: output, error: output,
      env: {"CRYSTAL_PATH" => library_path, "SSL_CERT_FILE" => (Path[Fixtures::DIRECTORY] / "ca.crt").to_s}, chdir: Fixtures::DIRECTORY)
    {status.success?, output.to_s}
  ensure
    file.try &.delete
  end

  # Turns an example into code that checks what it claims. Those that claim nothing
  # are only compiled.
  def self.check(io : IO, example : String, index : Int32) : Nil
    code = example.gsub("4433", "\#{PORT}")
    claims = code.includes?("# =>")
    code = code.gsub(/^( *)([^\n]+?) +# => ([^\n]*)$/m) { "#{$1}(#{$2}).inspect.should eq((#{$3}).inspect)" }
    io.puts "def example#{index}\n#{code}\nend"
    io.puts claims ? "example#{index}" : "example#{index} if ARGV.size > 100"
  end
end

describe "documentation" do
  it "has a program in the README that works" do
    readme = File.read(Documentation::ROOT / "README.md")
    program = Documentation.blocks(readme).first
    success, output = Documentation.run(program)
    output.should eq Documentation.blocks(readme, "text").first
    success.should be_true
  end

  it "has examples that work" do
    examples = Documentation.blocks(File.read(Documentation::ROOT / "README.md")).skip(1)
    Dir.glob(Documentation::ROOT / "src" / "**" / "*.cr") do |file|
      examples.concat(Documentation.comment_blocks(File.read(file)))
    end
    examples.size.should be > 15

    program = String.build do |io|
      io.puts %(require "web-transport"
        require "spec"
        # What the examples connect to.
        CONTEXT = OpenSSL::SSL::Context::Server.new
        CONTEXT.certificate_chain = "server.crt"
        CONTEXT.private_key = "server.key"
        SERVER = WebTransport::Server.new(CONTEXT) do |request|
          session = request.accept
          spawn do
            while datagram = session.receive_datagram
              session.send_datagram(datagram)
            end
          rescue WebTransport::SessionClosed
          end
          spawn do
            while stream = session.accept_stream(:unidirectional)
              text = stream.gets_to_end
              session.open_stream(:unidirectional) { |reply| reply << text }
            end
          rescue WebTransport::Error
          end
          while stream = session.accept_stream
            begin
              IO.copy(stream, stream)
            rescue WebTransport::Error
            ensure
              stream.close
            end
          end
        end
        PORT = SERVER.bind("localhost", 0).port
        spawn { SERVER.listen })
      examples.each_with_index { |example, index| Documentation.check(io, example, index) }
      io.puts %(puts "done")
    end
    _, output = Documentation.run(program)
    output.lines.first?.should eq("done"), output
  end
end
