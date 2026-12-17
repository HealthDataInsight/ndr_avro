# frozen_string_literal: true

require 'test_helper'

# Guards the MegaLinter workflow's triggers and token handling
class MegaLinterWorkflowTest < Minitest::Test
  def setup
    path = File.expand_path('../.github/workflows/mega-linter.yml', __dir__)
    @workflow = YAML.safe_load_file(path)
    @job = @workflow.dig('jobs', 'megalinter')
  end

  def test_relints_new_pr_commits
    assert_includes @workflow.dig('on', 'pull_request', 'types'), 'synchronize'
  end

  def test_runs_full_codebase_lint_on_push_to_main
    assert_equal ['main'], @workflow.dig('on', 'push', 'branches')
  end

  def test_job_cannot_write_contents
    assert_equal 'read', @job.dig('permissions', 'contents')
  end

  def test_checkout_does_not_persist_credentials
    checkout = @job['steps'].find { |step| step['uses'].to_s.start_with?('actions/checkout@') }

    assert_equal false, checkout.dig('with', 'persist-credentials')
    refute checkout['with'].key?('token'), 'checkout should use the default GITHUB_TOKEN'
  end
end
