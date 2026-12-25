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
    if definition = code.match(/\Adef (\w+)\((.*?)\)(?: |$)/)
      arguments = definition[2].scan(/: ([\w:]+)/).map { |type| "any(#{type[1]})" }
      return io.puts "#{code}\n#{definition[1]}(#{arguments.join(", ")}) if ARGV.size > 100"
    end
    claims = code.includes?("# =>")
    code = code.gsub(/^( *)([^\n]+?) +# => ([^\n]*)$/m) { "#{$1}(#{$2}).inspect.should eq((#{$3}).inspect)" }
    io.puts "def example#{index}\n#{code}\nend"
    io.puts claims ? "example#{index}" : "example#{index} if ARGV.size > 100"
  end
end

# All examples, the program in the README first.
private def examples : Array(String)
  examples = Documentation.blocks(File.read(Documentation::ROOT / "README.md"))
  Dir.glob(Documentation::ROOT / "src" / "**" / "*.cr") do |file|
    examples.concat(Documentation.comment_blocks(File.read(file)))
  end
  examples
end

describe "documentation" do
  it "has no loops whose variable is shared by the fibers that they start" do
    examples.each do |example|
      example.should_not match /^( *)while \w+ = [^\n]*\n(?:\1 +[^\n]*\n)*?\1 +[^\n]*\bspawn\b/m
    end
  end

  it "has servers that keep streams apart that come at the same time" do
    # Without binding them.
    servers = examples.select(&.includes?("IO.copy(stream, stream)")).select(&.includes?("Server.new(")).map do |example|
      example.lines.take_while { |line| !line.includes?("server.bind") }.join('\n').lchop("require \"web-transport\"")
    end
    servers.size.should eq 3

    program = String.build do |io|
      io.puts %(require "web-transport"
        CONTEXT = OpenSSL::SSL::Context::Server.new
        CONTEXT.certificate_chain = "server.crt"
        CONTEXT.private_key = "server.key"

        def check(server) : Nil
          port = server.bind("localhost", 0).port
          spawn { server.listen }
          right = Atomic(Int32).new(0)
          WebTransport.connect("https://localhost:\#{port}/") do |session|
            WaitGroup.wait do |group|
              100.times do |index|
                group.spawn do
                  session.open_stream do |stream|
                    stream.read_timeout = 20.seconds
                    stream << "stream " << index
                    stream.close_write
                    right.add(1) if stream.gets_to_end == "stream \#{index}"
                  end
                rescue error : IO::Error
                  puts error.message
                end
              end
            end
          end
          server.close
          puts right.get
        end)
      servers.each_with_index do |code, index|
        io.puts "def server#{index}\n#{code.gsub("OpenSSL::SSL::Context::Server.new", "CONTEXT")}\nserver\nend\ncheck(server#{index})"
      end
    end
    _, output = Documentation.run(program)
    output.should eq "100\n" * servers.size
  end

  it "has a program in the README that works" do
    readme = File.read(Documentation::ROOT / "README.md")
    program = Documentation.blocks(readme).first
    success, output = Documentation.run(program)
    output.should eq Documentation.blocks(readme, "text").first
    success.should be_true
  end

  it "has examples that work" do
    examples = examples().skip(1)
    examples.size.should be > 15

    program = String.build do |io|
      io.puts %(require "web-transport"
        require "spec"
        def any(type : T.class) : T forall T
          value = uninitialized T
          value
        end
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
            session.handle_streams(:unidirectional) do |stream|
              text = stream.gets_to_end
              session.open_stream(:unidirectional) { |reply| reply << text }
            end
          end
          session.handle_streams { |stream| IO.copy(stream, stream) }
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
