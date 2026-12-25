.PHONY: test

# Tests run in Docker. Select one target and its tests with:
#   make test TARGET=cppcoroservicelib_store_test TESTS=store_test
BUILD_TYPE ?= Debug
TARGET ?=
TESTS ?=

test:
	CPPCORO_BUILD_TARGET="$(TARGET)" CPPCORO_TEST_REGEX="$(TESTS)" \
		./scripts/test-conan.sh $(BUILD_TYPE)
