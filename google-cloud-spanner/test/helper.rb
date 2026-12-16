# Copyright 2016 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

require "simplecov"

gem "minitest"
require "minitest/autorun"
require "minitest/focus"
require "minitest/rg"

if ENV["CI"] || ENV["KOKORO_JOB_NAME"]
  # Load the shared JUnit preloader from googleapis/ruby-common-tools to format
  # minitest output as JUnit XML (writing to tmp/reports/sponge_log.xml).
  # This enables test result indexing and health tracking on TestGrid dashboards.
  begin
    require "gapic/minitest_junit_preloader"
  rescue LoadError
    # Fallback when running outside of Kokoro task environments without the preloader
  end
end


require "ostruct"
require "json"
require "base64"
require "google/cloud/spanner"
require "grpc"
require "data/user_pb"

class MockSpanner < Minitest::Spec
  let(:project) { "test" }
  let(:credentials) { OpenStruct.new(client: OpenStruct.new(updater_proc: Proc.new {})) }
  let(:spanner) do
    Google::Cloud::Spanner::Project.new(
      Google::Cloud::Spanner::Service.new(project, credentials, enable_leader_aware_routing: false)
    )
  end
  let(:default_session_request) {Google::Cloud::Spanner::V1::Session.new name: "", labels: {}, creator_role: "", multiplexed: true}

  # Register this spec type for when :spanner is used.
  register_spec_type(self) do |desc, *addl|
    addl.include? :mock_spanner
  end

  # Shutdown client is complicated if the default non-multiplex pool is used
  # since we don't want to do a slow-shutdown for that every time.
  # If a SessionCache is used the cleanup is simplified
  # @param client [::Google::Cloud::Spanner::Client]
  def shutdown_client! client
    # extract the pool
    # @type [::Google::Cloud::Spanner::Pool, ::Google::Cloud::Spanner::SessionCache]
    pool = client.instance_variable_get :@pool

    if (pool.is_a? ::Google::Cloud::Spanner::SessionCache)
      client.close
    else
      # remove all sessions so we don't have to handle the calls to session_delete
      pool.sessions_available = []
      pool.sessions_in_use = {}

      # close the client
      client.close

      # close the client
      shutdown_pool! pool
    end
  end

  def shutdown_pool! pool
    # ensure the pool's thread pool is also shut down
    thread_pool = pool.instance_variable_get :@thread_pool
    thread_pool.shutdown
    thread_pool.wait_for_termination 60
  end

  def instance_configs_hash
    {
      instance_configs: [
        { name: "projects/#{project}/instanceConfigs/regional-europe-west1",
          display_name: "EU West 1"},
        { name: "projects/#{project}/instanceConfigs/regional-us-west1",
          display_name: "US West 1"},
        { name: "projects/#{project}/instanceConfigs/regional-us-central1",
          display_name: "US Central 1"}
      ]
    }
  end

  def instance_config_hash
    instance_configs_hash[:instance_configs].last
  end

  def instances_hash
    { instances: 3.times.map { instance_hash } }
  end

  def instance_hash name: "instance-#{rand(9999)}", nodes: 1, processing_units: nil,
                    state: "READY", labels: {}
    {
      name: "projects/#{project}/instances/#{name}",
      config: "projects/#{project}/instanceConfigs/regional-us-central1",
      display_name: name.split("-").map(&:capitalize).join(" "),
      node_count: nodes,
      processing_units: processing_units,
      state: state,
      labels: labels
    }
  end

  def databases_hash instance_id: "my-instance-id"
    { databases: 3.times.map { database_hash(instance_id: instance_id) } }
  end

  def database_hash instance_id: "my-instance-id", database_id: "database-#{rand(9999)}",
                    state: "READY", create_time: nil, restore_info: {},
                    version_retention_period: "", earliest_version_time: nil,
                    encryption_config: {}, encryption_info: []
    {
      name: "projects/#{project}/instances/#{instance_id}/databases/#{database_id}",
      state: state,
      create_time: create_time,
      restore_info: restore_info,
      version_retention_period: version_retention_period,
      earliest_version_time: earliest_version_time,
      encryption_config: encryption_config,
      encryption_info: encryption_info
    }
  end

  def restore_info_hash source_type: "BACKUP", backup_info: {}
    {
      source_type: source_type,
      backup_info: backup_info
    }
  end

  def backup_info_hash instance_id: "my-instance-id", backup_id: "my-backup-id",
                       create_time: Time.now, source_database_id: "my-backup-source-database-id"
    {
      backup: "projects/#{project}/instances/#{instance_id}/backups/#{backup_id}",
      create_time: create_time,
      source_database: "projects/#{project}/instances/#{instance_id}/databases/#{source_database_id}"
    }
  end

  def backup_hash instance_id: "my-instance-id", database_id: "database-#{rand(9999)}",
                  backup_id: "backup-#{rand(9999)}", state: "READY", expire_time: Time.now + 36000,
                  version_time: Time.now - 3600, create_time: Time.now, size_bytes: 1024,
                  referencing_databases: ["db1"], encryption_info: nil
    {
      name: "projects/#{project}/instances/#{instance_id}/backups/#{backup_id}",
      database: "projects/#{project}/instances/#{instance_id}/databases/#{database_id}",
      state: state,
      expire_time: expire_time,
      version_time: version_time,
      create_time: create_time,
      size_bytes: size_bytes,
      referencing_databases: referencing_databases.map do |database|
        "projects/#{project}/instances/#{instance_id}/databases/#{database}"
      end,
      encryption_info: encryption_info
    }
  end

  def backups_hash instance_id: "my-instance-id"
    { backups: 3.times.map { backup_hash instance_id: instance_id } }
  end

  def project_path
    Google::Cloud::Spanner::Admin::Instance::V1::InstanceAdmin::Paths.project_path \
      project: project
  end

  def instance_path name
    Google::Cloud::Spanner::Admin::Instance::V1::InstanceAdmin::Paths.instance_path \
      project: project, instance: name
  end

  def database_path instance, name
    Google::Cloud::Spanner::Admin::Database::V1::DatabaseAdmin::Paths.database_path \
      project: project, instance: instance, database: name
  end

  def instance_config_path name
    Google::Cloud::Spanner::Admin::Instance::V1::InstanceAdmin::Paths.instance_config_path \
      project: project, instance_config: name
  end

  def session_path instance_id, database_id, session_id
    Google::Cloud::Spanner::V1::Spanner::Paths.session_path \
      project: project, instance: instance_id, database: database_id, session: session_id
  end

  def backup_path instance, backup
    Google::Cloud::Spanner::Admin::Database::V1::DatabaseAdmin::Paths.backup_path \
     project: project, instance: instance, backup: backup
  end

  def paged_enum_struct response
    OpenStruct.new(response: response)
  end

  def expect_execute_streaming_sql results_enum, session_name, sql,
                                   transaction: nil, params: nil, param_types: nil,
                                   resume_token: nil, partition_token: nil, seqno: nil,
                                   query_options: nil, request_options: nil, options: nil,
                                   directed_read_options: nil
    spanner.service.mocked_service.expect :execute_streaming_sql, results_enum do |request, gapic_options|
      request[:session] == session_name &&
      request[:sql] == sql &&
      request[:transaction] == transaction &&
      request[:params] == params &&
      request[:param_types] == param_types &&
      request[:resume_token] == resume_token &&
      request[:partition_token] == partition_token &&
      request[:seqno] == seqno &&
      request[:query_options] == query_options &&
      request[:request_options] == request_options &&
      request[:directed_read_options] == directed_read_options &&
      gapic_options == options
    end
  end

  def expect_begin_transaction transaction, tx_opts, options
    spanner.service.mocked_service.expect :begin_transaction, transaction do |request, gapic_options|
      request[:session].instance_of?(String) && request[:options] == tx_opts && gapic_options == options
    end
  end

  def assert_commit_response expected, actual
    timestamp = Google::Cloud::Spanner::Convert.timestamp_to_time actual.commit_timestamp
    _(expected.timestamp).must_equal timestamp

    unless actual.commit_stats
      _(expected.stats).must_be :nil?
      return
    end

    _(expected.stats.mutation_count).must_equal actual.commit_stats.mutation_count
  end

  def parse_descriptor_from_proto_string proto_string
      import_path = File.expand_path("data", __dir__)
      binfile = Tempfile.new
      Tempfile.create do |f|
        f.write proto_string
        f.flush
        system "protoc -o #{binfile.path} -I/:'#{import_path}' #{f.path}"
      end
      binfile.rewind
      Google::Protobuf::FileDescriptorSet.decode(binfile.read)
    ensure
      binfile.unlink
  end

  INVALID_DATABASE_IDS = {
    "contains a backtick" => "db`name",
    "contains a space" => "db name",
    "contains uppercase" => "MyDatabase",
    "is 1 character" => "a",
    "is 31 characters" => "a#{'b' * 29}c",
    "starts with a digit" => "1database",
    "starts with a hyphen" => "-database",
    "starts with an underscore" => "_database",
    "ends with a hyphen" => "database-",
    "ends with an underscore" => "database_",
    "contains a newline" => "valid-db\n",
    "has a valid ID after a newline" => "x`\nab",
    "is empty" => "",
    "is nil" => nil
  }.freeze

  VALID_EDGE_DATABASE_IDS = {
    "2 characters" => "ab",
    "30 characters" => "a#{'b' * 28}c",
    "an inner hyphen and underscore" => "my-db_01",
    "a symbol" => :my_db
  }.freeze

  def assert_rejects_database_id service
    mock = Minitest::Mock.new
    service.mocked_databases = mock
    err = assert_raises ArgumentError do
      yield
    end
    _(err.message).must_include "[a-z][a-z0-9_-]*[a-z0-9]"
    _(err.message).must_include "2 to 30"
    mock.verify
  end

  def assert_accepts_database_id service, instance_id, database_id, job_grpc
    create_res = Gapic::Operation.new(
      job_grpc, Object.new,
      result_type: Google::Cloud::Spanner::Admin::Database::V1::Database,
      metadata_type: Google::Cloud::Spanner::Admin::Database::V1::CreateDatabaseMetadata
    )
    mock = Minitest::Mock.new
    mock.expect :create_database, create_res, [{
      parent: instance_path(instance_id),
      create_statement: "CREATE DATABASE `#{database_id}`",
      extra_statements: [],
      encryption_config: nil
    }, ::Gapic::CallOptions]
    service.mocked_databases = mock

    job = yield

    mock.verify
    _(job).must_be_kind_of Google::Cloud::Spanner::Database::Job
    _(job).wont_be :done?
  end
end

# This is used to raise errors in an enumerator
class RaiseableEnumerator
  def initialize enum
    @enum = enum
  end

  def next
    v = @enum.next
    raise v if v.is_a? Class
    raise v if v.is_a? StandardError
    v
  end

  def method_missing method, *args
    @enum.send method, *args
  end

  def inspect
    "<#{self.class}>"
  end
end

class MockPagedEnumerable
  def initialize responses = []
    @responses = responses
    @current_index = 0
  end

  def response
    @responses[@current_index]
  end

  def next_page?
    response.next_page_token != ""
  end

  def next_page
    @current_index += 1
    response
  end
end

module SpannerUniverseDomainTestHelpers
  CUSTOM_UNIVERSE_DOMAIN = "myuniverse.example".freeze

  def self.ephemeral_rsa_pem
    @ephemeral_rsa_pem ||= begin
      require "openssl"
      OpenSSL::PKey::RSA.generate(2048).to_pem
    end
  end

  def reset_spanner_configs!
    Google::Cloud.configure.reset!
    if defined? Google::Cloud::Spanner::Admin::Database
      Google::Cloud::Spanner::Admin::Database.instance_variable_set :@configure, nil
      Google::Cloud::Spanner::Admin::Database::V1::DatabaseAdmin::Client.instance_variable_set :@configure, nil
    end
    if defined? Google::Cloud::Spanner::Admin::Instance
      Google::Cloud::Spanner::Admin::Instance.instance_variable_set :@configure, nil
      Google::Cloud::Spanner::Admin::Instance::V1::InstanceAdmin::Client.instance_variable_set :@configure, nil
    end
  end

  def build_sa_creds universe_domain, project_id: "project-id", quota_project_id: nil
    key_hash = {
      "type" => "service_account",
      "project_id" => project_id,
      "private_key_id" => "key-id",
      "private_key" => SpannerUniverseDomainTestHelpers.ephemeral_rsa_pem,
      "client_email" => "sa@#{project_id}.iam.gserviceaccount.com",
      "client_id" => "123456789",
      "auth_uri" => "https://accounts.google.com/o/oauth2/auth",
      "token_uri" => "https://oauth2.googleapis.com/token",
      "universe_domain" => universe_domain
    }
    key_hash["quota_project_id"] = quota_project_id if quota_project_id
    Google::Cloud::Spanner::Credentials.new key_hash
  end

  def build_gce_creds project_id: "project-id"
    require "googleauth"
    gce_raw = Google::Auth::GCECredentials.new
    gce_raw.define_singleton_method :fetch_access_token! do |*_args|
      raise "unexpected MDS fetch_access_token! call"
    end
    Google::Cloud::Spanner::Credentials.new gce_raw, project_id: project_id
  end

  def build_external_account_creds universe_domain, project_id: "project-id"
    require "googleauth"
    require "stringio"
    ext_raw = Google::Auth::ExternalAccount::Credentials.make_creds(
      json_key_io: StringIO.new(
        {
          "type" => "external_account",
          "universe_domain" => universe_domain,
          "audience" => "//iam.googleapis.com/projects/123/locations/global/workloadIdentityPools/p/providers/pr",
          "subject_token_type" => "urn:ietf:params:oauth:token-type:jwt",
          "token_url" => "https://sts.#{universe_domain}/v1/token",
          "credential_source" => { "file" => "/tmp/nonexistent-subject-token" }
        }.to_json
      )
    )
    Google::Cloud::Spanner::Credentials.new ext_raw, project_id: project_id
  end

  def capture_grpc_channels
    dummy_channel = GRPC::Core::Channel.new "localhost:4567", {}, :this_channel_is_insecure
    recorded = []
    channel_stub = lambda do |host, args, creds|
      recorded << { host: host, args: args, creds: creds }
      dummy_channel
    end
    GRPC::Core::Channel.stub :new, channel_stub do
      yield recorded
    end
    recorded
  ensure
    dummy_channel&.close
  end

  def assert_grpc_channels recorded, count:, host:, insecure: false, check_user_agent: false
    assert_equal count, recorded.size
    recorded.each do |call|
      assert_equal host, call[:host]
      assert_equal 1, call[:args]["grpc.service_config_disable_resolution"]
      assert_match(/\Agrpc-ruby\//, call[:args]["grpc.primary_user_agent"]) if check_user_agent
      if insecure
        assert_equal :this_channel_is_insecure, call[:creds]
      else
        assert_kind_of GRPC::Core::ChannelCredentials, call[:creds]
      end
    end
  end
end
