return function()
	local ManagedSync = require(script.Parent.ManagedSync)
	describe("managed sync control validation", function()
		it("requires a protocol and explicit loopback identity", function()
			expect(ManagedSync.validate({ protocolVersion = 2, kind = "status" })).to.equal(false)
			local request = {
				protocolVersion = 1,
				kind = "attach",
				bindingId = "a",
				expectedSessionId = "server",
				controllerToken = "token",
				baseUrl = "http://127.0.0.1:1234",
			}
			expect(ManagedSync.validate(request)).to.equal(true)
			request.baseUrl = "http://localhost:1234"
			expect(ManagedSync.validate(request)).to.equal(true)
			request.baseUrl = "http://localhost.example.com:1234"
			expect(ManagedSync.validate(request)).to.equal(false)
			request.baseUrl = "http://example.com:1234"
			expect(ManagedSync.validate(request)).to.equal(false)
			request.baseUrl = "http://127.0.0.1:1234"
			request.bindingId = nil
			expect(ManagedSync.validate(request)).to.equal(false)
		end)
		it("does not accept a copied connection as a reconnect", function()
			local owner = setmetatable({
				active = true,
				request = { bindingId = "current", expectedSessionId = "server", controllerToken = "token" },
			}, ManagedSync)
			local result = owner:control({
				protocolVersion = 1,
				kind = "reconnect",
				bindingId = "old",
				expectedSessionId = "server",
				controllerToken = "token",
				baseUrl = "http://127.0.0.1:1234",
			})
			expect(result.error).to.equal("stale managed Studio binding")
			expect(owner.command).to.equal(nil)
		end)
		it("requires explicit reconnect when the controller replaces its server", function()
			local original = {
				bindingId = "current",
				expectedSessionId = "old-server",
				controllerToken = "token",
				baseUrl = "http://127.0.0.1:1234",
			}
			local owner = setmetatable({ active = true, request = original, error = "prior tick failed" }, ManagedSync)
			local request = table.clone(original)
			request.protocolVersion = 1
			request.kind = "attach"
			request.expectedSessionId = "replacement-server"
			expect(owner:control(request).error).to.equal("stale managed Studio binding")
			expect(owner.command).to.equal(nil)
			request.kind = "reconnect"
			expect(owner:control(request).error).to.equal(nil)
			expect(owner.command.expectedSessionId).to.equal("replacement-server")
			expect(owner.error).to.equal(nil)
		end)

		it("serializes control requests without starting a second worker", function()
			local owner = setmetatable({ busy = true }, ManagedSync)
			local result = owner:control({
				protocolVersion = 1,
				kind = "attach",
				bindingId = "a",
				expectedSessionId = "server",
				controllerToken = "token",
				baseUrl = "http://127.0.0.1:1234",
			})
			expect(result.error).to.equal("managed sync command already pending")
		end)
	end)
	describe("managed source barrier", function()
		it("never reapplies source after the held revision is acknowledged", function()
			local owner = setmetatable({
				call = function()
					return {
						revision = 4,
						digest = "four",
						appliedRevision = 4,
						appliedDigest = "four",
						hold = { quiescent = true },
					}
				end,
				sync = {
					__initialSync = function()
						error("must not apply held source")
					end,
				},
			}, ManagedSync)
			owner:tick()
			expect(owner.state).to.equal("applied")
		end)
		it("acknowledges a hold only after the complete source application", function()
			local applied, acknowledged = false, false
			local owner = setmetatable({
				call = function(_, operation, _, fields)
					if operation == "status" then
						return { revision = 4, digest = "four", hold = { quiescent = false } }
					end
					expect(applied).to.equal(true)
					expect(fields.revision).to.equal(4)
					expect(fields.digest).to.equal("four")
					acknowledged = true
					return {
						revision = 4,
						digest = "four",
						appliedRevision = 4,
						appliedDigest = "four",
						hold = { quiescent = true },
					}
				end,
				sync = {
					__initialSync = function()
						return {
							await = function()
								applied = true
								return true, { agentRevision = 4, agentDigest = "four" }
							end,
						}
					end,
				},
			}, ManagedSync)
			owner:tick()
			expect(acknowledged).to.equal(true)
		end)
		it("uses incremental patches after hydration so property resets survive", function()
			local applied, acknowledged = false, false
			local owner = setmetatable({
				initialApplied = true,
				call = function(_, operation)
					if operation == "ack" then
						expect(applied).to.equal(true)
						acknowledged = true
					end
					return { revision = 5, digest = "five" }
				end,
				sync = {
					__initialSync = function()
						error("must not hydrate again")
					end,
					applyManagedChanges = function()
						return {
							await = function()
								applied = true
								return true, { agentRevision = 5, agentDigest = "five" }
							end,
						}
					end,
				},
			}, ManagedSync)
			owner:tick()
			expect(acknowledged).to.equal(true)
		end)
		it("refuses to acknowledge partial or failed reconciliation", function()
			local acknowledged = false
			local owner = setmetatable({
				call = function(_, operation)
					if operation == "ack" then
						acknowledged = true
					end
					return { revision = 4, digest = "four" }
				end,
				sync = {
					__initialSync = function()
						return {
							await = function()
								return false, "unapplied changes"
							end,
						}
					end,
				},
			}, ManagedSync)
			local ok = pcall(function()
				owner:tick()
			end)
			expect(ok).to.equal(false)
			expect(acknowledged).to.equal(false)
		end)
		it("authenticates the replacement before stopping the old connection", function()
			local stopped, verified = false, false
			local replacement = { kind = "reconnect", expectedSessionId = "new-server" }
			local owner = setmetatable({
				active = true,
				request = { expectedSessionId = "old-server" },
				call = function(_, operation, useController, _, targetRequest)
					expect(useController).to.equal(true)
					if operation == "status" then
						expect(targetRequest).to.equal(replacement)
						expect(stopped).to.equal(false)
						verified = true
						return {}
					end
					expect(operation).to.equal("bind")
					expect(stopped).to.equal(true)
					error("stop test after authenticated replacement")
				end,
				sync = {
					stop = function()
						expect(verified).to.equal(true)
						stopped = true
					end,
				},
			}, ManagedSync)
			pcall(function()
				owner:execute(replacement)
			end)
			expect(verified).to.equal(true)
			expect(stopped).to.equal(true)
			expect(owner.request).to.equal(replacement)
		end)
		it("keeps a cached held revision intact even when its server disappears", function()
			local stopped, contacted = false, false
			local owner = setmetatable({
				active = true,
				request = { expectedSessionId = "old-server" },
				status = { hold = { leaseId = "held" } },
				call = function()
					contacted = true
					return {}
				end,
				sync = {
					stop = function()
						stopped = true
					end,
				},
			}, ManagedSync)
			local ok = pcall(function()
				owner:execute({ kind = "reconnect", expectedSessionId = "new-server" })
			end)
			expect(ok).to.equal(false)
			expect(contacted).to.equal(false)
			expect(stopped).to.equal(false)
			expect(owner.active).to.equal(true)
		end)

		it("permits explicit dead-server abandonment only as detach without apply", function()
			local stopped, contacted = false, false
			local owner = setmetatable({
				active = true,
				request = { expectedSessionId = "dead-server" },
				status = { hold = { leaseId = "held" } },
				call = function()
					contacted = true
				end,
				sync = {
					stop = function()
						stopped = true
					end,
				},
			}, ManagedSync)
			local request = {
				protocolVersion = 1,
				kind = "detach",
				abandon = true,
				bindingId = "binding",
				controllerToken = "controller",
				expectedSessionId = "dead-server",
			}
			expect(ManagedSync.validate(request)).to.equal(true)
			owner:execute(request)
			expect(stopped).to.equal(true)
			expect(contacted).to.equal(false)
			expect(owner.active).to.equal(false)
			expect(owner.status).to.equal(nil)
			request.kind = "reconnect"
			expect(ManagedSync.validate(request)).to.equal(false)
		end)

		it("leaves a held connection intact when reconnect authorization fails", function()
			local stopped = false
			local owner = setmetatable({
				active = true,
				request = { expectedSessionId = "server" },
				call = function()
					error("source hold prevents detach")
				end,
				sync = {
					stop = function()
						stopped = true
					end,
				},
			}, ManagedSync)
			local ok = pcall(function()
				owner:execute({ kind = "reconnect", expectedSessionId = "server" })
			end)
			expect(ok).to.equal(false)
			expect(stopped).to.equal(false)
			expect(owner.active).to.equal(true)
		end)
	end)
end
