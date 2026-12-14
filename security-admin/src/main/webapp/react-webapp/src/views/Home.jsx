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

import React, { Component } from "react";
import ServiceDefinitions from "./ServiceManager/ServiceDefinitions";
import { Button, Tab, Tabs } from "react-bootstrap";
import withRouter from "Hooks/withRouter";
import { hasAccessToTab, isKeyAdmin, isSystemAdmin } from "Utils/XAUtils";
import CustomBreadcrumb from "./CustomBreadcrumb";

class Home extends Component {
  constructor(props) {
    super(props);
    this.state = {
      isTagView: this.props.isTagView,
      activeKey: this.activeTab(),
      loader: false,
      zoneSelected: false
    };
  }

  // Called by ServiceDefinitions whenever a Security Zone is selected or cleared
  onZoneChange = (zoneSelected) => {
    this.setState({ zoneSelected });
  };

  tabChange = (tabName) => {
    this.props.navigate(`/policymanager/${tabName}`);
  };

  componentDidUpdate(nextProps, prevState) {
    let activeTabVal = this.activeTab();

    if (prevState.activeKey !== activeTabVal) {
      this.setState({ activeKey: this.activeTab() });
    }
  }

  activeTab = () => {
    let activeTabVal;
    if (this.props.location.pathname) {
      if (this.props.location.pathname == "/policymanager/resource") {
        activeTabVal = "resource";
      } else if (this.props.location.pathname == "/policymanager/tag") {
        activeTabVal = "tag";
      }
    }
    return activeTabVal;
  };

  disableTabs = (loader) => {
    const elements = [
      { id: "resourceSelectedZone", className: "disabledEvents" },
      { id: "tagSelectedZone", className: "disabledEvents" },
      { selector: "sidebar-header", className: "disabledEvents" },
      { id: "rangerIcon", className: "disabledCursor" }
    ];
    elements.forEach((element) => {
      const target = element.id
        ? document.getElementById(element.id)
        : document.getElementsByClassName(element.selector)?.[0];

      if (target) {
        if (loader) {
          target.classList.add(element.className);
        } else {
          target.classList.remove(element.className);
        }
      }
    });
    this.setState({ loader: loader });
  };

  render() {
    return (
      <>
        <div className="header-wraper">
          <h3 className="wrap-header bold">Service Manager</h3>
          <CustomBreadcrumb />
        </div>
        <div className="position-relative">
          <div
            className={`position-absolute top-0 end-0 me-3 mt-1 ${
              this.state.loader || this.state.zoneSelected ? "not-allowed" : ""
            }`}
            title={
              this.state.zoneSelected
                ? "Services cannot be added while filtering Security Zones"
                : "Add Service"
            }
          >
            {(isSystemAdmin() || isKeyAdmin()) && (
              <Button
                variant="primary"
                size="sm"
                onClick={() => this.props.navigate("/service/create-service")}
                disabled={this.state.loader || this.state.zoneSelected}
                data-id="addService"
                data-cy="addService"
              >
                <i className="fa-fw fa fa-plus"></i> Add Service
              </Button>
            )}
          </div>
        </div>
        <div>
          <Tabs
            id="ServiceManager"
            activeKey={this.state.activeKey}
            onSelect={(tabKey) => this.tabChange(tabKey)}
            className={`${this.state.loader ? "not-allowed" : ""}`}
          >
            {hasAccessToTab("Resource Based Policies") && (
              <Tab
                eventKey="resource"
                title="Resource"
                disabled={this.state.loader ? true : false}
              >
                {!this.state.isTagView && (
                  <ServiceDefinitions
                    isTagView={this.state.isTagView}
                    disableTabs={this.disableTabs}
                    onZoneChange={this.onZoneChange}
                  ></ServiceDefinitions>
                )}
              </Tab>
            )}
            {hasAccessToTab("Tag Based Policies") && (
              <Tab
                eventKey="tag"
                title="Tag"
                disabled={this.state.loader ? true : false}
              >
                {this.state.isTagView && (
                  <ServiceDefinitions
                    isTagView={this.state.isTagView}
                    disableTabs={this.disableTabs}
                    onZoneChange={this.onZoneChange}
                  ></ServiceDefinitions>
                )}
              </Tab>
            )}
          </Tabs>
        </div>
      </>
    );
  }
}

export default withRouter(Home);
