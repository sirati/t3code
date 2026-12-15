Pod::Spec.new do |s|
  s.name = 'T3QuicTunnel'
  s.version = '1.0.0'
  s.summary = 'In-process Rust QUIC flaky-link tunnel client for T3 Code mobile.'
  s.description = 'Provides BBR, 0-RTT, connection migration, and adaptive packet duplication in-process for T3 Code mobile clients.'
  s.author = 'T3 Tools'
  s.homepage = 'https://t3tools.com'
  s.platform = :ios, '18.0'
  s.source = { :path => '.' }
  s.static_framework = true
  s.dependency 'ExpoModulesCore'
  s.source_files = '*.swift'
end
