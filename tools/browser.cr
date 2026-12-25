# Lets a real browser use a server in all the ways that tools/browser.html knows, and
# checks what it finds:
#
#     browser chrome|firefox [EXECUTABLE]
#
# The browser runs without a window, with a new profile that is deleted, and trusts
# the certificate only because of its hash. It is searched if EXECUTABLE is not given.
require "file_utils"
require "http/server"
require "json"
require "./support/service"
require "../spec/support/fixtures"

class Browser
  LIMIT     = 5.minutes
  ARGUMENTS = {
    "chrome"  => {"--headless=new", "--user-data-dir=PROFILE", "--no-first-run", "--disable-gpu", "--disable-background-networking", "--disable-component-update", "--disable-sync"}.to_a,
    "firefox" => {"--headless", "--no-remote", "--profile", "PROFILE"}.to_a,
  }
  # What each browser is known not to be able to. Anything else has to pass.
  GAPS = {
    "chrome"  => [] of String,
    "firefox" => ["cancelling a stream with a code"],
  }
  # For Firefox, which has no arguments for this.
  PREFERENCES = <<-JS
    user_pref("app.update.auto", false);
    user_pref("app.update.disabledForTesting", true);
    user_pref("datareporting.policy.dataSubmissionEnabled", false);
    JS
  EXECUTABLES = {
    "chrome"  => {"google-chrome", "chromium", "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"}.to_a,
    "firefox" => {"firefox", "/Applications/Firefox.app/Contents/MacOS/firefox"}.to_a,
  }

  @arguments : Array(String)
  @executable : String
  @gaps : Array(String)
  @loaded = false
  @reports = Channel(String).new(100)

  def initialize(name : String, executable : String?)
    @arguments = ARGUMENTS[name]? || abort "Unknown browser #{name}"
    @gaps = GAPS[name]
    executable ||= EXECUTABLES[name].find { |candidate| Process.find_executable(candidate) }
    @executable = executable || abort "#{name} is not installed"
  end

  # Returns whether all tests passed, except for the known gaps.
  def run : Bool
    context, hash = Fixtures.self_signed
    server = serve(context, WebTransport::OriginPolicy.same_host)
    strict = serve(context, WebTransport::OriginPolicy.new({"https://example.com"}))
    settings = {url: "https://127.0.0.1:#{server.addresses.first.port}", strict: "https://127.0.0.1:#{strict.addresses.first.port}", hash: hash.to_a}
    pages = pages(settings.to_json)
    page = pages.bind_tcp("127.0.0.1", 0)
    spawn { pages.listen }
    passed = open("http://127.0.0.1:#{page.port}/") { check_reports }
    pages.close
    {server, strict}.each(&.close(Time::Span::ZERO))
    passed
  end

  private def serve(context, origins) : WebTransport::Server
    server = WebTransport::Server.new(context, origins: origins) { |request| Service.call(request) }
    server.bind("127.0.0.1", 0)
    spawn { server.listen }
    server
  end

  private def pages(settings) : HTTP::Server
    page = File.read("#{__DIR__}/browser.html").sub("SETTINGS", settings)
    HTTP::Server.new do |context|
      case context.request.path
      when "/report" then context.request.body.try { |body| @reports.send(body.gets_to_end) }
      when "/"
        context.response.content_type = "text/html"
        context.response.print page
      else context.response.respond_with_status(:not_found)
      end
    end
  end

  private def open(url, &) : Bool
    profile = File.tempname("browser")
    Dir.mkdir(profile)
    File.write("#{profile}/user.js", PREFERENCES)
    log = File.open("#{profile}.log", "w+")
    # Firefox should not get a window even if it restarts itself.
    process = Process.new(@executable, @arguments.map(&.sub("PROFILE", profile)) + [url], env: {"MOZ_HEADLESS" => "1"}, output: log, error: log)
    passed = yield
    process.terminate unless process.terminated?
    process.wait
    # What it logs is only interesting if it did not even load the page.
    puts File.read(log.path) unless @loaded
    passed
  ensure
    log.try(&.delete)
    remove(profile) if profile
  end

  # Processes that the browser has started can still write for a moment.
  private def remove(directory) : Nil
    10.times do
      return FileUtils.rm_rf(directory)
    rescue File::Error
      sleep 200.milliseconds
    end
  end

  private def check_reports : Bool
    passed = gaps = 0
    deadline = Time.instant + LIMIT
    loop do
      select
      when line = @reports.receive
        @loaded = true
        puts line
        passed += 1 if line.starts_with?("ok: ")
        gaps += 1 if @gaps.any? { |gap| line.starts_with?("GAP: #{gap}: ") }
        next unless line.starts_with?("END ")
        count = line.lchop("END ").to_i
        puts "#{passed} of #{count} passed, and #{gaps} known gaps of the browser"
        return passed + gaps == count && passed > gaps
      when timeout(Math.max(deadline - Time.instant, Time::Span::ZERO))
        puts "The browser does not get any further"
        return false
      end
    end
  end
end

abort "usage: browser chrome|firefox [EXECUTABLE]" unless 1 <= ARGV.size <= 2
Log.setup(:warn)
STDOUT.sync = true
exit(Browser.new(ARGV[0], ARGV[1]?).run ? 0 : 1)
