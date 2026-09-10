-- Execute the actual TestEZ component specifications outside Studio. The
-- engine/network/reconciler dependencies are injected; this is not live QA.
local fs = require("@lune/fs")
local luau = require("@lune/luau")
local modules = {
	ManagedBuild = "rojo-agent-v1:component-test-build",
	ApiContext = {},
	ServeSession = {},
	Config = { version = {} },
	Version = {
		display = function()
			return "7.7.0+rbxmux.1"
		end,
	},
}
local parent = {
	ManagedBuild = "ManagedBuild",
	ApiContext = "ApiContext",
	ServeSession = "ServeSession",
	Config = "Config",
	Version = "Version",
	ManagedSync = "ManagedSync",
}
local tests = 0
local environment = {
	game = {
		GetService = function()
			return {
				GenerateGUID = function()
					return "fresh-plugin-nonce"
				end,
				IsEdit = function()
					return true
				end,
			}
		end,
	},
	script = { Parent = parent },
	require = function(name)
		return assert(modules[name], "unexpected dependency: " .. name)
	end,
	describe = function(_, callback)
		callback()
	end,
	it = function(name, callback)
		local ok, err = pcall(callback)
		assert(ok, name .. ": " .. tostring(err))
		tests += 1
		print("PASS " .. name)
	end,
	expect = function(value)
		return {
			to = {
				equal = function(expected)
					assert(value == expected, "expected " .. tostring(expected) .. ", got " .. tostring(value))
				end,
			},
		}
	end,
}
modules.ManagedSync =
	luau.load(fs.readFile("plugin/src/ManagedSync.lua"), { debugName = "ManagedSync", environment = environment })()
luau.load(fs.readFile("plugin/src/ManagedSync.spec.lua"), { debugName = "ManagedSync.spec", environment = environment })()()
print(tostring(tests) .. " managed sync component tests passed; Studio acceptance remains separate")
