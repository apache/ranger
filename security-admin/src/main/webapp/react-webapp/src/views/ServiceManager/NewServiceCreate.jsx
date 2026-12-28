/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

import React, { useState } from "react";
import { Button, Col, Modal, Row } from "react-bootstrap";
import { useNavigate } from "react-router-dom";
import Select from "react-select";
import { sortBy } from "lodash";
import { selectInputCustomStyles } from "Components/CommonComponents";
import { getServiceDef } from "Utils/appState";
import { commonBreadcrumb, hasAccessToTab } from "Utils/XAUtils";
import ServiceForm from "./ServiceForm";

function NewServiceCreate() {
  const navigate = useNavigate();
  const [selectedType, setSelectedType] = useState(null);
  // Type the user picked while a form is already open; applied only after confirming the reset
  const [resetServiceFormType, setResetServiceFormType] = useState(null);

  const handleTypeChange = (option) => {
    if (selectedType?.value === option.value) {
      return;
    }
    if (selectedType) {
      setResetServiceFormType(option);
    } else {
      setSelectedType(option);
    }
  };

  const handleResetServiceForm = () => {
    setSelectedType(resetServiceFormType);
    setResetServiceFormType(null);
  };

  // Offer only the service types of the tabs user can access
  const { serviceDefs, tagServiceDefs } = getServiceDef();
  const allowedDefs = [
    ...(hasAccessToTab("Resource Based Policies") ? serviceDefs : []),
    ...(hasAccessToTab("Tag Based Policies") ? tagServiceDefs : [])
  ];
  const serviceTypeOptions = sortBy(allowedDefs, "name").map((def) => ({
    value: def.id,
    label: def.displayName.toUpperCase(),
    name: def.name
  }));

  return (
    <>
      <div className="clearfix">
        <div className="header-wraper">
          <h3 className="wrap-header bold">Create Service</h3>
          {commonBreadcrumb(["ServiceManager", "ServiceCreate"], {})}
        </div>
      </div>
      <div className="p-3 pb-0">
        <Row>
          <Col xs={12}>
            <p className="form-header">Select Service Type :</p>
            <Row className="form-group">
              <Col xs={3}>
                <label
                  htmlFor="service-type-select"
                  className="form-label float-end"
                >
                  Service Type *
                </label>
              </Col>
              <Col xs={4}>
                <Select
                  inputId="service-type-select"
                  options={serviceTypeOptions}
                  value={selectedType}
                  onChange={handleTypeChange}
                  placeholder="Select Service Type"
                  styles={selectInputCustomStyles}
                  menuPlacement="auto"
                  tabSelectsValue={false}
                />
              </Col>
            </Row>
            {/* Once a type is chosen, ServiceForm shows its own Cancel button */}
            {!selectedType && (
              <div className="row form-actions">
                <div className="col-md-9 offset-md-3">
                  <span className="not-allowed d-inline-block">
                    <Button
                      variant="primary"
                      type="submit"
                      className="btn-sm"
                      size="sm"
                      disabled
                      data-id="save"
                      data-cy="save"
                    >
                      Add
                    </Button>
                  </span>
                  <Button
                    variant="secondary"
                    type="button"
                    className="btn-sm"
                    size="sm"
                    onClick={() => navigate(-1)}
                    data-id="cancel"
                    data-cy="cancel"
                  >
                    Cancel
                  </Button>
                </div>
              </div>
            )}
          </Col>
        </Row>
      </div>
      {selectedType && (
        <ServiceForm
          key={selectedType.value}
          params={{ serviceDefId: selectedType.value }}
          hideHeader
        />
      )}
      <Modal
        show={!!resetServiceFormType}
        onHide={() => setResetServiceFormType(null)}
        centered
      >
        <Modal.Header closeButton>
          <Modal.Title>Confirm Service Type Change</Modal.Title>
        </Modal.Header>
        <Modal.Body>
          <p className="mt-2 mb-0 text-muted">
            Switching the service type will clear all existing service details
            and configuration, and load the default configuration for the
            selected service type. Do you want to proceed?
          </p>
        </Modal.Body>
        <Modal.Footer>
          <Button
            variant="secondary"
            size="sm"
            onClick={() => setResetServiceFormType(null)}
          >
            Cancel
          </Button>
          <Button variant="danger" size="sm" onClick={handleResetServiceForm}>
            Reset form
          </Button>
        </Modal.Footer>
      </Modal>
    </>
  );
}

export default NewServiceCreate;
