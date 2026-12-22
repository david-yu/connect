// Copyright 2024 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package license

import (
	"errors"
	"fmt"

	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/redpanda-data/common-go/license"
)

// LoadFromResources attempts to access a license service from a provided
// resources handle and returns the current license it tracks. An error is
// returned if the license service cannot be accessed or cannot provide license
// information.
func LoadFromResources(res *service.Resources) (license.RedpandaLicense, error) {
	svc := getSharedService(res)
	if svc == nil {
		return nil, errors.New("unable to access license service")
	}

	l := svc.loadedLicense.Load()
	if l == nil {
		return nil, errors.New("unable to access license information")
	}

	return *l, nil
}

// CheckRunningEnterprise returns a non-nil error if the instance of Redpanda
// Connect is not operating with a valid enterprise license.
func CheckRunningEnterprise(res *service.Resources) error {
	// A binary that does not register a license service, such as
	// redpanda-connect-community, cannot run enterprise features. Report this
	// as a missing license and not as an internal fault, because the
	// community bundle can import enterprise components.
	if getSharedService(res) == nil {
		return errEnterpriseLicenseRequired
	}
	l, err := LoadFromResources(res)
	if err != nil {
		return err
	}
	return checkEnterprise(l)
}

func checkEnterprise(l license.RedpandaLicense) error {
	if !l.AllowsEnterpriseFeatures() || !l.IncludesProduct(license.ProductConnect) {
		return errEnterpriseLicenseRequired
	}
	return nil
}

// RequiredAtStartup makes a valid Redpanda Enterprise license a condition for
// starting when it is set to "true". It is set at link time, so that a
// distribution can enforce it in a way that no flag, environment variable or
// container entrypoint override turns off.
var RequiredAtStartup string

// CheckStartup validates the license before the CLI initializes any components.
// Keep the validated license for RegisterService so that all streams use the
// same license even if a mounted file changes during startup.
func (c *Config) CheckStartup() error {
	if RequiredAtStartup != "true" {
		return nil
	}
	s := Service{conf: *c}
	l, err := s.readAndValidateLicense()
	if err != nil {
		return fmt.Errorf("%w: %w", errStartupLicenseRequired, err)
	}
	if err := checkEnterprise(l); err != nil {
		return fmt.Errorf("%w: %w", errStartupLicenseRequired, err)
	}
	c.startupLicense = l
	return nil
}

var errStartupLicenseRequired = errors.New("refusing to start, this build of Redpanda Connect only runs with a license, set it with REDPANDA_LICENSE, REDPANDA_LICENSE_FILEPATH, --redpanda-license or the file " + defaultLicenseFilepath)

var errEnterpriseLicenseRequired = errors.New("this feature requires a valid Redpanda Enterprise Edition license that includes the Connect product. For more information check out: https://docs.redpanda.com/connect/get-started/licensing/")

type sharedServiceKeyType int

var sharedServiceKey sharedServiceKeyType

func setSharedService(res *service.Resources, svc *Service) {
	res.SetGeneric(sharedServiceKey, svc)
}

func getSharedService(res *service.Resources) *Service {
	reg, _ := res.GetGeneric(sharedServiceKey)
	if reg == nil {
		return nil
	}
	return reg.(*Service)
}
